"""订阅洗版 - 规则驱动自动匹配下载"""

from __future__ import annotations
import asyncio
import uuid
import logging
import os
import re
import time
from datetime import datetime
from urllib.parse import quote, unquote, urlparse
import httpx
from fastapi import APIRouter, HTTPException, Body
from overlay.refiner_engine.config import settings
from pydantic import BaseModel
from overlay.refiner_engine.models.schemas import SubscribeRule
from overlay.refiner_engine.database import (
    save_subscribe_rule, list_subscribe_rules, get_subscribe_rule,
    count_confirmed_upgrades_by_rule,
    delete_subscribe_rule, add_subscribe_log, list_subscribe_logs,
    get_subscribe_logs_for_item, load_quality_cache,
    add_subscribe_review, list_subscribe_reviews, update_subscribe_review, update_subscribe_review_result,
    claim_subscribe_review_processing,
    clear_subscribe_reviews, get_subscribe_review,
    add_subscribe_ignore, remove_subscribe_ignore, list_subscribe_ignores, get_subscribe_ignore_ids,
    has_processed_item, delete_subscribe_history, build_subscribe_media_key,
    reconcile_pending_subscribe_reviews, delete_pending_subscribe_reviews,
)
from overlay.refiner_engine.services.emby import EmbyClient
from overlay.refiner_engine.services.moviepilot import MoviePilotClient
from overlay.refiner_engine.services.hdhive import HDHiveClient
from overlay.refiner_engine.services.telegram import TelegramNotifier, _fmt_bytes, _fmt_resolution, _fmt_codec, _fmt_hdr, _fmt_quality
from overlay.refiner_engine.services.transfer_verify import verify_hdhive_transfer_visible
from overlay.refiner_engine.services.quality_scanner import (
    calculate_quality_score,
    parse_filename_resolution,
    parse_filename_codec,
    parse_filename_video_range,
)
from overlay.hdhive_transfer_folders import resolve_hdhive_category_folder

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/refiner/subscribe", tags=["订阅洗版"])

_run_status = {"running": False, "progress": 0, "current": "", "total": 0, "processed": 0}
_path_size_cache: dict[str, tuple[float, int]] = {}
_PATH_SIZE_CACHE_TTL = 600.0
_remote_size_cache: dict[str, tuple[float, int]] = {}
_REMOTE_SIZE_CACHE_TTL = 600.0
_REMOTE_SIZE_FAILURE_TTL = 30.0
_REMOTE_SIZE_TIMEOUT = 8.0
_REMOTE_SIZE_CONCURRENCY = 4
_STRM_READ_LIMIT = 8192
_STALE_REVIEW_PRUNE_TTL = 300.0
_STALE_REVIEW_PRUNE_CONCURRENCY = 8
_REVIEW_HYDRATE_CONCURRENCY = 6
_REVIEW_HYDRATE_TIMEOUT = 8.0
_REVIEW_HYDRATE_CACHE_TTL = 300.0
_REVIEW_HYDRATE_FAILURE_TTL = 30.0
_REVIEW_HYDRATION_REPLACE_KEYS = {
    "metadata_source",
    "quality_score",
    "resolution",
    "video_codec",
    "video_range",
    "versions",
    "media_source_count",
    "versions_verified",
}
_TRANSFER_VERIFY_INTERVAL = 20.0
_TRANSFER_VERIFY_TIMEOUT = 900.0
_stale_review_prune_lock = asyncio.Lock()
_stale_review_prune_last_run = 0.0
_stale_review_prune_task: asyncio.Task | None = None
_review_hydration_cache: dict[str, tuple[float, dict]] = {}
_review_hydration_task: asyncio.Task | None = None
_transfer_verify_tasks: dict[int, asyncio.Task] = {}
_transfer_submit_tasks: dict[int, asyncio.Task] = {}
_symedia_transfer_lock = asyncio.Lock()
_run_start_lock = asyncio.Lock()
_matching_task: asyncio.Task | None = None
_background_stopping = False
_PUBLIC_SEARCH_RESULT_KEYS = {
    "_source_label",
    "audio_encode",
    "description",
    "imdbid",
    "is_unlocked",
    "labels",
    "name",
    "pan_type",
    "peers",
    "remark",
    "resolution",
    "seeders",
    "share_size",
    "site_name",
    "size",
    "source",
    "source_type",
    "subtitle",
    "subtitle_language",
    "subtitle_type",
    "title",
    "unlock_points",
    "user",
    "video_codec",
    "video_encode",
    "video_range",
    "video_resolution",
    "year",
}


class HistoryDownloadControlPayload(BaseModel):
    action: str
    delete_files: bool = True


def _review_already_handled_response(review: dict) -> dict:
    """审核项已不在 pending 时返回幂等响应，避免前端/旧按钮弹错误。"""
    status = review.get("status", "")
    label = {
        "approved": "已通过",
        "rejected": "已拒绝",
        "ignored": "已忽略",
        "failed": "已失败",
        "processing": "正在处理",
    }.get(status, "已处理")
    message = review.get("message") or ""
    text = f"审核项{label}: {message}" if message else f"审核项{label}"
    return {
        "status": "success",
        "message": text,
        "data": {"already_handled": True, "review_status": status},
    }


def _public_search_result(result: dict) -> dict:
    """Return only display-safe fields from a stored search result."""
    if not isinstance(result, dict):
        return {}

    public: dict = {}
    for key in _PUBLIC_SEARCH_RESULT_KEYS:
        if key not in result:
            continue
        value = result.get(key)
        if key == "user" and isinstance(value, dict):
            public[key] = {"nickname": value.get("nickname", "")}
        else:
            public[key] = value
    detail_url = _public_hdhive_detail_url(result)
    if detail_url:
        public["detail_url"] = detail_url
    resolution_labels = _search_resolution_labels(result)
    if resolution_labels:
        public["video_resolution"] = resolution_labels
    if result.get("_raw"):
        public["_redacted"] = True
    return public


def _public_hdhive_detail_url(result: dict) -> str:
    """Return a safe HDHive/Re0 resource page without query parameters or credentials."""
    allowed_hosts = {
        "hdhive.com": "https://hdhive.com",
        "www.hdhive.com": "https://hdhive.com",
        "re0.me": "https://re0.me",
        "www.re0.me": "https://re0.me",
    }
    for key in ("detail_url", "page_url", "resource_url", "slug"):
        value = str(result.get(key) or "").strip()
        if not value:
            continue
        try:
            parsed = urlparse(value)
            host = (parsed.hostname or "").lower()
            if (
                parsed.scheme != "https"
                or host not in allowed_hosts
                or parsed.username
                or parsed.password
                or parsed.port not in (None, 443)
                or not re.fullmatch(
                    r"/resource/[a-zA-Z0-9_-]{1,32}/[a-zA-Z0-9_-]{8,128}/?",
                    parsed.path,
                )
            ):
                continue
        except ValueError:
            continue
        return f"{allowed_hosts[host]}{parsed.path.rstrip('/')}"
    return ""


def _public_review(review: dict) -> dict:
    """Trim sensitive execution fields before returning review rows to browsers."""
    item = dict(review or {})
    stored_result = item.get("search_result") if isinstance(item.get("search_result"), dict) else {}
    if item.get("status") == "processing":
        item["processing_stage"] = str(stored_result.get("_transfer_stage") or "processing")
        try:
            item["processing_started_at"] = float(stored_result.get("_transfer_submitted_at") or 0)
        except (TypeError, ValueError):
            item["processing_started_at"] = 0
    item.pop("media_key", None)
    item.pop("candidate_rank", None)
    item["search_result"] = _public_search_result(stored_result)
    return item


def _should_cleanup_history_download_task(logs: list[dict]) -> bool:
    """失败的缺集下载历史删除时，同步尝试清理下载器任务。"""
    markers = (
        "缺集 MP 下载失败",
        "拆包筛选未确认",
        "qBittorrent",
        "Transmission",
        "downloader=",
        "hash=",
        "torrent_id=",
        "未在种子文件中识别到目标集",
    )
    for log in logs or []:
        if log.get("rule_name") != "缺集管理" or log.get("action") != "error":
            continue
        message = str(log.get("message") or "")
        if any(marker in message for marker in markers):
            return True
    return False


def _history_resource_title(message: str) -> str:
    match = re.search(r"资源[:：]\s*(.*?)(?:\s+·\s+|$)", str(message or ""))
    return match.group(1).strip() if match else ""


def _history_seasons(text: str) -> set[int]:
    value = str(text or "")
    seasons: set[int] = set()
    for match in re.finditer(r"(?<![a-z0-9])s0?(\d{1,2})\s*(?:-|~|至|到)\s*s?0?(\d{1,2})(?![a-z0-9])", value, re.I):
        start = int(match.group(1))
        end = int(match.group(2))
        seasons.update(range(min(start, end), max(start, end) + 1))
    for match in re.finditer(r"(?<![a-z0-9])s0?(\d{1,2})(?![a-z0-9])", value, re.I):
        seasons.add(int(match.group(1)))
    for match in re.finditer(r"第\s*0?(\d{1,2})\s*季", value, re.I):
        seasons.add(int(match.group(1)))
    return seasons


def _history_download_match_consistent(item: dict) -> bool:
    expected = _history_seasons(
        " ".join([
            str(item.get("_history_item_name") or ""),
            str(item.get("_history_resource_title") or item.get("title") or item.get("name") or ""),
        ])
    )
    actual = _history_seasons(str(item.get("ui_download_name") or ""))
    return not expected or not actual or bool(expected & actual)


def _history_download_hint_fields(log: dict) -> dict:
    """提取日志中保存的下载器指纹；有指纹但找不到任务时可判定为已离开下载器。"""
    text = "\n".join(
        part
        for part in (
            str(log.get("message") or ""),
            str(log.get("item_name") or ""),
            str(log.get("item_id") or ""),
        )
        if part
    )
    hash_match = re.search(r"(?:hash|torrent_hash)\s*=\s*([a-f0-9]{16,40})", text, re.I)
    id_match = re.search(r"(?:torrent_id|transmission_id)\s*=\s*(\d+)", text, re.I)
    name_match = re.search(r"(?:torrent_name|name)\s*=\s*\"([^\"]{3,180})\"", text, re.I)
    downloader_match = re.search(r"downloader\s*=\s*([^\s;\n]+)", text, re.I)
    if not any((hash_match, id_match, name_match, downloader_match)):
        return {}
    return {
        "download_hash": hash_match.group(1).strip().lower() if hash_match else "",
        "download_id": id_match.group(1).strip() if id_match else "",
        "download_name": name_match.group(1).strip() if name_match else "",
        "download_downloader": downloader_match.group(1).strip() if downloader_match else "",
    }


async def _verify_hdhive_transfer_visible(result: dict, resp: dict | None, **kwargs) -> dict:
    """兼容旧调用名，实际校验逻辑由共享服务统一维护。"""
    return await verify_hdhive_transfer_visible(result, resp, **kwargs)


def _transfer_started_at(review: dict) -> float:
    result = review.get("search_result") if isinstance(review.get("search_result"), dict) else {}
    try:
        submitted_at = float(result.get("_transfer_submitted_at") or 0)
    except (TypeError, ValueError):
        submitted_at = 0.0
    if submitted_at > 0:
        return submitted_at
    updated_at = str(review.get("updated_at") or "").strip()
    if updated_at:
        try:
            return datetime.fromisoformat(updated_at).timestamp()
        except ValueError:
            pass
    return time.time()


async def _mark_transfer_processing(review: dict, resp: dict, origin_status: str) -> None:
    data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
    target_folder = str(
        data.get("_target_folder")
        or settings.symedia_parent_id
        or settings.cloud115_folder_id
        or "0"
    )
    await update_subscribe_review_result(
        int(review["id"]),
        "processing",
        "115 转存已提交，等待资源落地入库",
        {
            "_transfer_submitted_at": time.time(),
            "_transfer_target_folder": target_folder,
            "_transfer_origin_status": str(origin_status or "transferred"),
            "_transfer_stage": "verifying",
        },
    )
    await _add_review_activity(review, "processing", "Symedia 已完成提交，正在确认 115 目录与入库状态")
    _schedule_transfer_verification(int(review["id"]))


async def _watch_transfer_verification(review_id: int) -> None:
    last_message = "115 转存已提交，等待资源落地入库"
    while True:
        review = await get_subscribe_review(review_id)
        if not review or review.get("status") != "processing":
            return
        result = review.get("search_result") if isinstance(review.get("search_result"), dict) else {}
        submitted_at = _transfer_started_at(review)
        elapsed = max(0.0, time.time() - submitted_at)
        response = {
            "data": {
                "_target_folder": str(
                    result.get("_transfer_target_folder")
                    or settings.symedia_parent_id
                    or settings.cloud115_folder_id
                    or "0"
                )
            }
        }
        try:
            origin_status = str(result.get("_transfer_origin_status") or "")
            verify = await _verify_hdhive_transfer_visible(
                result,
                response,
                attempts=1,
                delay_seconds=0,
                # Symedia 明确返回 already_owned 时，账号内既有匹配资源即可确认；
                # 新转存仍限定本次提交时间，避免把旧同名文件误判为刚刚入库。
                account_search_after=(
                    0.0 if origin_status == "already_owned" else max(0.0, submitted_at - 30)
                ),
            )
            last_message = str(verify.get("message") or last_message)
            if verify.get("ok"):
                matched_names = verify.get("matched_names") or []
                matched_name = str(matched_names[0] if matched_names else "").strip()
                message = "转存成功（115 已确认资源入库）"
                await update_subscribe_review_result(
                    review_id,
                    "approved",
                    message,
                    {
                        "_transfer_verified_at": time.time(),
                        "_transfer_verify_mode": str(verify.get("mode") or "target_folder"),
                        "_transfer_matched_name": matched_name,
                    },
                )
                await add_subscribe_log(
                    review.get("rule_id", ""),
                    review.get("rule_name", ""),
                    "transfer",
                    review.get("item_name", ""),
                    review.get("item_id", ""),
                    message,
                )
                logger.info("[Subscribe] 115 延迟入库确认: review_id=%s item=%s", review_id, matched_name)
                return
        except Exception as exc:
            last_message = str(exc)
            logger.warning("[Subscribe] 115 延迟入库校验异常 review_id=%s: %s", review_id, exc)
        if elapsed >= _TRANSFER_VERIFY_TIMEOUT:
            message = f"115 转存已提交，但 15 分钟内未确认资源入库: {last_message}"
            await update_subscribe_review(
                review_id,
                "failed",
                message,
            )
            await _add_review_activity(review, "error", message)
            return
        await asyncio.sleep(_TRANSFER_VERIFY_INTERVAL)


def _schedule_transfer_verification(review_id: int) -> None:
    if _background_stopping:
        return
    review_id = int(review_id)
    existing = _transfer_verify_tasks.get(review_id)
    if existing and not existing.done():
        return
    task = asyncio.create_task(_watch_transfer_verification(review_id))
    _transfer_verify_tasks[review_id] = task

    def _done(done: asyncio.Task) -> None:
        if _transfer_verify_tasks.get(review_id) is done:
            _transfer_verify_tasks.pop(review_id, None)
        if not done.cancelled() and done.exception():
            logger.error("[Subscribe] 115 延迟入库任务异常 review_id=%s: %s", review_id, done.exception())

    task.add_done_callback(_done)


def _exception_detail(exc: BaseException) -> str:
    detail = str(exc).strip()
    return detail or type(exc).__name__


async def _add_review_activity(review: dict, action: str, message: str) -> None:
    try:
        await add_subscribe_log(
            review.get("rule_id", ""),
            review.get("rule_name", ""),
            action,
            review.get("item_name", ""),
            review.get("item_id", ""),
            message,
        )
    except Exception as exc:
        logger.warning(
            "[Subscribe] 写入后台处理日志失败 review_id=%s: %s",
            review.get("id"),
            _exception_detail(exc),
        )



def _resolve_transfer_slug(result: dict | None) -> str:
    """从审核结果里解析可转存标识；兼容历史 URL slug / CMS 纯 slug。"""
    if not isinstance(result, dict):
        return ""
    for key in ("hdhive_slug", "slug", "page_url", "resource_url", "detail_url"):
        value = str(result.get(key) or "").strip()
        if value:
            return value
    return ""


def _transfer_engine_label() -> str:
    mode = str(getattr(settings, "hdhive_mode", "") or "").strip().lower()
    if mode == "cms":
        return "CMS 影巢"
    if mode == "openapi":
        return "OpenAPI 影巢"
    return "Symedia"


async def _start_quark_review_transfer(review: dict, unlock_data: dict) -> dict:
    """Unlocked a Quark share: enqueue the existing quark115 worker."""
    from overlay import gap_quark_import

    try:
        info = await asyncio.to_thread(gap_quark_import.enqueue_review, review, unlock_data)
    except gap_quark_import.QuarkUnavailable as exc:
        raise ValueError(str(exc)) from None
    except gap_quark_import.QuarkSkip as exc:
        raise ValueError(f"未执行跨盘转存：{exc}") from None
    except gap_quark_import.QuarkGapError as exc:
        raise ValueError(f"夸克跨盘转存失败：{exc}") from None
    gap_quark_import.mark_review_processing(
        int(review.get("id") or 0),
        str(info.get("job_id") or ""),
        f"已提交夸克跨盘转存：{info.get('reason') or ''}",
    )
    return info


def _quark_unlock_data(resp: dict | None) -> dict:
    if not isinstance(resp, dict) or str(resp.get("status") or "") != "not_115":
        return {}
    data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
    share_url = str(data.get("share_url") or data.get("full_url") or data.get("url") or "")
    if "pan.quark.cn" not in share_url.lower():
        return {}
    return data

async def _execute_transfer_review(review_id: int) -> None:
    """在后台串行执行影巢转存，避免 HTTP 请求和页面按钮长时间卡住。"""
    review = await get_subscribe_review(review_id)
    if not review or review.get("status") != "processing":
        return

    try:
        item_id = str(review.get("item_id") or "").strip()
        if item_id:
            existence = (await _verify_emby_item_ids([item_id])).get(item_id)
            if existence is False:
                raise ValueError("Emby 条目已不存在，已停止转存")
            if existence is None:
                raise ValueError("暂时无法确认 Emby 条目状态，请稍后重试")

        result = review.get("search_result") if isinstance(review.get("search_result"), dict) else {}
        slug = _resolve_transfer_slug(result)
        if not slug:
            raise ValueError("无转存标识")
        folder_info = await _resolve_review_transfer_folder(review, result)
        folder_id = str(folder_info["folder_id"])
    except Exception as exc:
        detail = _exception_detail(exc)
        logger.warning("[Subscribe] 后台转存预检失败 review_id=%s: %s", review_id, detail)
        await update_subscribe_review(review_id, "failed", detail)
        await _add_review_activity(review, "error", f"后台转存失败: {detail}")
        return

    await update_subscribe_review_result(
        review_id,
        "processing",
        "正在后台提交 " + _transfer_engine_label() + " 转存",
        {"_transfer_stage": "submitting"},
    )
    engine = _transfer_engine_label()
    await _add_review_activity(review, "processing", f"开始后台提交 {engine} 转存")
    logger.info("[Subscribe] 后台转存开始 review_id=%s item=%s engine=%s", review_id, review.get("item_name", ""), engine)
    hd = HDHiveClient()
    try:
        async with _symedia_transfer_lock:
            resp = await hd.unlock_and_transfer(slug, folder_id)
        latest = await get_subscribe_review(review_id)
        if not latest or latest.get("status") != "processing":
            return
        review = latest
        if not resp:
            raise ValueError("转存失败（HDHive API 无响应）")
        status = str(resp.get("status") or "")
        if isinstance(resp, dict):
            data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
            data.setdefault("_target_folder", folder_id)
            if folder_info.get("path"):
                data.setdefault("_target_folder_path", folder_info["path"])
            resp["data"] = data
        logger.info("[Subscribe] %s 转存响应 review_id=%s status=%s", engine, review_id, status or "unknown")
        quark_data = _quark_unlock_data(resp)
        if quark_data:
            info = await _start_quark_review_transfer(review, quark_data)
            await _add_review_activity(
                review,
                "processing",
                f"影巢为夸克分享，已提交 quark115 跨盘转存（任务 {str(info.get('job_id') or '')[:8]}）",
            )
            logger.info(
                "[Subscribe] 夸克跨盘转存已提交 review_id=%s job=%s mode=%s",
                review_id,
                info.get("job_id"),
                info.get("mode"),
            )
            return
        if status not in ("transferred", "already_owned"):
            raise ValueError(resp.get("message") or f"转存异常: {status or 'unknown'}")

        verify = await _verify_hdhive_transfer_visible(
            result,
            resp,
            account_search_after=0.0 if status == "already_owned" else None,
        )
        if isinstance(resp, dict):
            resp["cloud115_verify"] = verify
        if not verify.get("ok"):
            if verify.get("pending"):
                await _mark_transfer_processing(review, resp, status)
                return
            raise ValueError(verify.get("message") or "115 目标目录未确认转存文件")

        message = "资源已在 115 中" if status == "already_owned" else "转存成功"
        await update_subscribe_review(review_id, "approved", message)
        await _add_review_activity(review, "transfer", f"审核通过 - {message}")
    except httpx.TimeoutException as exc:
        detail = _exception_detail(exc)
        await update_subscribe_review_result(
            review_id,
            "processing",
            f"{_transfer_engine_label()} 响应超时，正在后台确认 115 入库（{detail}）",
            {
                "_transfer_stage": "verify_after_timeout",
                "_transfer_submit_error": detail,
                "_transfer_submitted_at": _transfer_started_at(review),
                "_transfer_target_folder": folder_id,
                "_transfer_target_folder_path": str(folder_info.get("path") or ""),
            },
        )
        await _add_review_activity(review, "processing", f"{_transfer_engine_label()} 响应超时，转入 115 后台确认（{detail}）")
        _schedule_transfer_verification(review_id)
    except Exception as exc:
        detail = _exception_detail(exc)
        logger.warning("[Subscribe] 后台转存失败 review_id=%s: %s", review_id, detail)
        await update_subscribe_review(review_id, "failed", detail)
        await _add_review_activity(review, "error", f"后台转存失败: {detail}")
    finally:
        await hd.close()


def _schedule_transfer_submission(review_id: int) -> None:
    if _background_stopping:
        return
    review_id = int(review_id)
    existing = _transfer_submit_tasks.get(review_id)
    if existing and not existing.done():
        return
    task = asyncio.create_task(_execute_transfer_review(review_id))
    _transfer_submit_tasks[review_id] = task

    def _done(done: asyncio.Task) -> None:
        if _transfer_submit_tasks.get(review_id) is done:
            _transfer_submit_tasks.pop(review_id, None)
        if not done.cancelled() and done.exception():
            logger.error("[Subscribe] 后台转存任务异常 review_id=%s: %s", review_id, done.exception())

    task.add_done_callback(_done)


async def resume_processing_transfer_verifications() -> int:
    reviews = await list_subscribe_reviews("processing")
    for review in reviews:
        result = review.get("search_result") if isinstance(review.get("search_result"), dict) else {}
        if result.get("_execution_kind") == "quark_transfer":
            from overlay import gap_quark_import

            job = gap_quark_import.job_status(str(result.get("_quark_job_id") or ""))
            if not job:
                continue
            if job.get("status") == "done":
                await update_subscribe_review(
                    int(review["id"]), "approved", f"夸克跨盘入库成功（{job.get('done') or 0} 个文件）"
                )
            elif job.get("status") in {"failed", "canceled"}:
                await update_subscribe_review(
                    int(review["id"]), "failed", str(job.get("error") or "夸克跨盘转存失败")[:300]
                )
            elif job.get("status") == "partial":
                await update_subscribe_review(
                    int(review["id"]), "failed", "夸克跨盘部分失败，旧文件未清理"
                )
            continue
        if result.get("_execution_kind") == "download":
            message = "下载提交被服务重启中断，请先确认 MoviePilot 状态后重新审核"
            await update_subscribe_review(int(review["id"]), "failed", message)
            await _add_review_activity(review, "error", message)
            continue
        if result.get("_transfer_stage") in {"queued", "submitting"}:
            _schedule_transfer_submission(int(review["id"]))
        else:
            _schedule_transfer_verification(int(review["id"]))
    return len(reviews)


async def _annotate_project_download_logs(logs: list[dict]) -> list[dict]:
    """只给本项目历史里的下载日志关联下载器状态，不展示外部手动任务。"""
    probes: list[dict] = []
    indexes: list[int] = []
    for idx, log in enumerate(logs or []):
        if log.get("action") != "download" or not log.get("item_id"):
            continue
        title = _history_resource_title(str(log.get("message") or "")) or str(log.get("item_name") or "")
        if not title:
            continue
        probes.append({
            "title": title,
            "name": title,
            "_history_item_name": str(log.get("item_name") or ""),
            "_history_resource_title": title,
        })
        indexes.append(idx)

    if not probes:
        return logs

    annotated: list[dict] = []
    mp = MoviePilotClient()
    try:
        annotated = await mp.annotate_downloader_statuses(probes[:120])
    except Exception:
        logger.exception("[Subscribe] 读取项目下载状态失败")
        return logs
    finally:
        await mp.close()

    updated = [dict(log) for log in logs]
    for idx, item in zip(indexes[:len(annotated)], annotated):
        if not item.get("ui_download_task"):
            hint_fields = _history_download_hint_fields(updated[idx])
            if hint_fields:
                updated[idx].update({
                    "download_task": False,
                    "download_status": "error",
                    "download_label": "任务已删除",
                    "download_progress": 0,
                    "download_speed": 0,
                    "download_eta": 0,
                    "download_name": hint_fields.get("download_name") or "",
                    "download_id": hint_fields.get("download_id") or hint_fields.get("download_hash") or "",
                    "download_hash": hint_fields.get("download_hash") or "",
                    "download_state": "missing",
                    "download_downloader": hint_fields.get("download_downloader") or "",
                    "download_downloader_type": "",
                })
            continue
        if not _history_download_match_consistent(item):
            continue
        updated[idx].update({
            "download_task": True,
            "download_status": item.get("ui_download_status") or "",
            "download_label": item.get("ui_download_label") or "",
            "download_progress": item.get("ui_download_progress", 0),
            "download_speed": item.get("ui_download_speed", 0),
            "download_eta": item.get("ui_download_eta", 0),
            "download_name": item.get("ui_download_name") or "",
            "download_id": item.get("ui_download_id") or "",
            "download_hash": item.get("ui_download_hash") or "",
            "download_state": item.get("ui_download_state") or "",
            "download_downloader": item.get("ui_downloader") or "",
            "download_downloader_type": item.get("ui_downloader_type") or "",
        })
    return updated


def _normalise_codec(value: str) -> str:
    """统一编码命名，便于当前文件和搜索结果比较。"""
    text = (value or "").lower()
    if re.search(r"\bav1\b", text):
        return "av1"
    if re.search(r"\b(?:h[ ._-]?265|x265|hevc)\b", text):
        return "hevc"
    if re.search(r"\b(?:h[ ._-]?264|x264|avc)\b", text):
        return "h264"
    if re.search(r"\bmpeg[ ._-]?4\b", text):
        return "mpeg4"
    if re.search(r"\bmpeg[ ._-]?2\b", text):
        return "mpeg2"
    if re.search(r"\bvc[ ._-]?1\b", text):
        return "vc1"
    return ""


def _normalise_video_range(value: str) -> str:
    """统一 HDR/SDR 命名。"""
    text = (value or "").lower()
    if re.search(r"\b(?:dovi|dolby[ ._-]?vision|dv)\b", text):
        return "dolby_vision"
    if re.search(r"\bhdr10\+?\b|\bhdr\b|\bhlg\b", text):
        return "hdr"
    if re.search(r"\bsdr\b", text):
        return "sdr"
    return ""


def _get_video_codec(res: dict) -> str:
    """从搜索结果提取编码信息（hevc / h264 / av1 / etc）"""
    # MP: video_encode (mapped from meta.video_encode)
    codec = _normalise_codec(res.get("video_encode") or res.get("video_codec") or "")
    if codec:
        return codec
    # 标题/简介兜底，覆盖 MP 与 HDHive
    return _normalise_codec(" ".join([
        str(res.get("title") or ""),
        str(res.get("name") or ""),
        str(res.get("description") or ""),
        str(res.get("remark") or ""),
    ]))


def _get_video_range(res: dict) -> str:
    """从搜索结果提取 HDR 信息（hdr / dolby_vision / sdr）"""
    # 直接字段
    vr = _normalise_video_range(res.get("video_range") or "")
    if vr:
        return vr
    return _normalise_video_range(" ".join([
        str(res.get("title") or ""),
        str(res.get("name") or ""),
        str(res.get("description") or ""),
        str(res.get("remark") or ""),
    ]))


_RESOLUTION_LABEL_PATTERNS = (
    ("4K", re.compile(r"(?<![a-z0-9])(?:4k|uhd|2160p?|3840\s*x\s*2160)(?![a-z0-9])", re.I)),
    ("1080p", re.compile(r"(?<![a-z0-9])(?:1080[pi]?|fhd|1920\s*x\s*1080)(?![a-z0-9])", re.I)),
    ("720p", re.compile(r"(?<![a-z0-9])(?:720[pi]?|1280\s*x\s*720)(?![a-z0-9])", re.I)),
    ("576p", re.compile(r"(?<![a-z0-9])576[pi]?(?![a-z0-9])", re.I)),
    ("480p", re.compile(r"(?<![a-z0-9])480[pi]?(?![a-z0-9])", re.I)),
    ("360p", re.compile(r"(?<![a-z0-9])360[pi]?(?![a-z0-9])", re.I)),
)


def _search_resolution_labels(res: dict) -> list[str]:
    """Resolve search-quality labels from fields and human-readable metadata."""
    if not isinstance(res, dict):
        return []
    raw_values: list[str] = []
    for key in ("video_resolution", "resolution"):
        value = res.get(key)
        if isinstance(value, list):
            raw_values.extend(str(item or "") for item in value)
        elif value not in (None, ""):
            raw_values.append(str(value))
    raw_values.extend(
        str(res.get(key) or "")
        for key in ("title", "name", "description", "remark")
    )
    text = " ".join(raw_values)
    if not text.strip():
        return []
    return [
        label
        for label, pattern in _RESOLUTION_LABEL_PATTERNS
        if pattern.search(text)
    ]


def _extract_quality(res: dict) -> str:
    """从搜索结果提取质量标记字符串"""
    # MP 结果: resolution 字段 ("4K", "1080p")
    q = (res.get("resolution") or "").lower()
    if q:
        return q
    # HDHive 结果: video_resolution 数组 (["4K", "1080p"])
    vr = res.get("video_resolution") or []
    if vr and isinstance(vr, list):
        return vr[0].lower()
    labels = _search_resolution_labels(res)
    return labels[0].lower() if labels else ""


def _media_type_from_item(item: dict) -> str:
    """Infer the media type used by HDHive/Symedia from an Emby quality-cache item."""
    item_type = (item.get("type") or "").strip().lower()
    if item_type in ("series", "season", "episode", "tv", "tvshow"):
        return "tv"
    return "movie"


def _review_media_type(review: dict, result: dict | None = None) -> str:
    current_quality = review.get("current_quality") if isinstance(review.get("current_quality"), dict) else {}
    for source in (result or {}, current_quality, review):
        if not isinstance(source, dict):
            continue
        value = str(source.get("media_type") or source.get("type") or "").strip()
        if value:
            return value
    return ""


async def _resolve_review_transfer_folder(review: dict, result: dict | None = None) -> dict:
    folder_info = await resolve_hdhive_category_folder(_review_media_type(review, result))
    if not str(folder_info.get("folder_id") or "").strip():
        raise ValueError("未解析到 115 转存目录")
    return folder_info


def _extract_height(quality_str: str) -> int:
    """从质量标记提取高度值，用于比较"更好" """
    q = quality_str.lower()
    if any(k in q for k in ["2160", "4k", "uhd"]):
        return 2160
    if "1080" in q:
        return 1080
    if "720" in q:
        return 720
    if "480" in q:
        return 480
    if "360" in q:
        return 360
    return 0


def _height_from_resolution(resolution: str) -> int:
    """从 3840x2160 / 2160p / 4K 等字符串提取高度。"""
    text = (resolution or "").lower()
    if "x" in text:
        try:
            width_text, height_text = text.rsplit("x", 1)
            width = int(width_text)
            height = int(height_text)
            if width >= 3800 or height >= 2000:
                return 2160
            return height
        except ValueError:
            pass
    return _extract_height(text)


def _resolution_label(width: int, height: int) -> str:
    if width > 0 and height > 0:
        return f"{width}x{height}"
    return ""


def _pick_video_stream(sources: list[dict]) -> tuple[dict, dict]:
    """从 MediaSources 中挑出首个可用视频流。"""
    for source in sources or []:
        for stream in (source.get("MediaStreams") or []):
            if stream.get("Type") == "Video":
                return source, stream
    return {}, {}


def _source_identity(source: dict) -> tuple[str, str, str]:
    source = source if isinstance(source, dict) else {}
    return (
        str(source.get("Id") or "").strip(),
        str(source.get("Path") or "").replace("\\", "/").strip(),
        str(source.get("Name") or "").strip(),
    )


def _same_media_source(left: dict, right: dict) -> bool:
    left_id, left_path, left_name = _source_identity(left)
    right_id, right_path, right_name = _source_identity(right)
    if left_id and right_id:
        return left_id == right_id
    if left_path and right_path:
        return left_path == right_path
    return bool(left_name and right_name and left_name == right_name)


def _merge_media_source_pool(primary: list[dict], detailed: list[dict]) -> list[dict]:
    """Keep Emby's source order while filling missing fields from playback data."""

    primary_sources = [dict(source) for source in primary or [] if isinstance(source, dict)]
    detailed_sources = [dict(source) for source in detailed or [] if isinstance(source, dict)]
    if not primary_sources:
        return detailed_sources
    if not detailed_sources:
        return primary_sources

    merged: list[dict] = []
    matched: set[int] = set()
    for source in primary_sources:
        result = dict(source)
        for index, candidate in enumerate(detailed_sources):
            if index in matched or not _same_media_source(source, candidate):
                continue
            matched.add(index)
            for key, value in candidate.items():
                replace_strm_container = (
                    key == "Container"
                    and str(result.get("Container") or "").lower() == "strm"
                    and bool(value)
                )
                if (
                    replace_strm_container
                    or key not in result
                    or result.get(key) in (None, "", 0, [], {})
                ):
                    result[key] = value
            break
        merged.append(result)

    for index, source in enumerate(detailed_sources):
        if index not in matched:
            merged.append(dict(source))
    return merged


def _normalise_media_version_fields(version: dict) -> dict:
    result = dict(version or {})
    path = str(result.get("path") or "")
    if not result.get("resolution") or result.get("resolution") == "0x0":
        parsed_res = parse_filename_resolution(path)
        if parsed_res:
            result["resolution"] = _resolution_label(*parsed_res)
        else:
            match = re.search(r"(?<!\d)(\d{3,4})p(?!\d)", path.replace("\\", "/").rsplit("/", 1)[-1], re.I)
            if match:
                height = int(match.group(1))
                if 2000 <= height <= 4320:
                    result["resolution"] = f"3840x{height}"
    if not result.get("video_codec"):
        result["video_codec"] = parse_filename_codec(path)
    if not result.get("video_range"):
        result["video_range"] = parse_filename_video_range(path)
    result["size_bytes"] = _positive_int(result.get("size_bytes"))
    if not result.get("file_name"):
        result["file_name"] = (
            path.replace("\\", "/").rsplit("/", 1)[-1]
            or str(result.get("name") or "")
        )
    return result


async def _build_current_media_versions(
    current: dict,
    item: dict,
    sources: list[dict],
    primary_source: dict,
) -> list[dict]:
    versions: list[dict] = []
    seen: set[tuple[str, str, str]] = set()
    for source in sources or []:
        if not isinstance(source, dict):
            continue
        identity = _source_identity(source)
        if identity in seen:
            continue
        seen.add(identity)
        is_primary = _same_media_source(source, primary_source)
        path = str(
            source.get("Path")
            or (item.get("Path") if is_primary else "")
            or (current.get("path") if is_primary else "")
            or ""
        ).strip()
        _, video_stream = _pick_video_stream([source])
        width = _positive_int(video_stream.get("Width"))
        height = _positive_int(video_stream.get("Height"))
        resolution = _resolution_label(width, height) if width and height else ""
        if not resolution:
            parsed_res = parse_filename_resolution(path)
            if parsed_res:
                resolution = _resolution_label(*parsed_res)
            else:
                match = re.search(r"(?<!\d)(\d{3,4})p(?!\d)", path.replace("\\", "/").rsplit("/", 1)[-1], re.I)
                if match:
                    height_label = int(match.group(1))
                    if 2000 <= height_label <= 4320:
                        resolution = f"3840x{height_label}"
        codec = str(video_stream.get("Codec") or parse_filename_codec(path) or "")
        video_range = str(
            video_stream.get("VideoRange")
            or parse_filename_video_range(path)
            or ""
        )
        size_bytes = _positive_int(source.get("Size"))
        if not size_bytes and is_primary:
            size_bytes = (
                _positive_int(item.get("Size"))
                or _positive_int(current.get("size_bytes"))
            )
        if not size_bytes and path:
            size_bytes = await asyncio.to_thread(_local_media_path_size, path)
        file_name = (
            path.replace("\\", "/").rsplit("/", 1)[-1]
            or str(source.get("Name") or "")
            or str(item.get("Name") or "")
            or str(current.get("name") or "")
        )
        container = str(source.get("Container") or "")
        if not container and "." in file_name:
            container = file_name.rsplit(".", 1)[-1].lower()
        version = {
            "id": str(source.get("Id") or ""),
            "name": str(source.get("Name") or file_name),
            "file_name": file_name,
            "path": path,
            "container": container,
            "size_bytes": size_bytes,
            "resolution": resolution,
            "video_codec": codec,
            "video_range": video_range,
            "quality_score": calculate_quality_score({
                "Path": path,
                "MediaSources": [source],
            }),
            "is_primary": is_primary,
        }
        versions.append(_normalise_media_version_fields(version))

    await _fill_remote_media_version_sizes(versions)

    if not versions and isinstance(item, dict) and (item.get("Path") or item.get("Name")):
        versions.append(_normalise_media_version_fields({
            "id": str(item.get("Id") or ""),
            "name": str(item.get("Name") or current.get("name") or ""),
            "path": str(item.get("Path") or current.get("path") or ""),
            "container": str(item.get("Container") or ""),
            "size_bytes": _positive_int(item.get("Size")) or _positive_int(current.get("size_bytes")),
            "resolution": str(current.get("resolution") or ""),
            "video_codec": str(current.get("video_codec") or ""),
            "video_range": str(current.get("video_range") or ""),
            "quality_score": _positive_int(current.get("quality_score")),
            "is_primary": True,
        }))
    return versions


def _is_strm_file(path: str) -> bool:
    if not path:
        return False
    return path.lower().split("?", 1)[0].split("#", 1)[0].endswith(".strm")


def _is_bluray_directory(current: dict) -> bool:
    """识别蓝光目录型电影。"""
    path = str(current.get("path") or "").lower()
    if "/bdmv/" in path or path.endswith("/bdmv"):
        return True
    return "bluray" in str(current.get("container") or "").lower()


def _positive_int(value: object) -> int:
    try:
        number = int(value or 0)
    except (TypeError, ValueError):
        return 0
    return number if number > 0 else 0


def _local_media_path_size(path: str) -> int:
    """Emby 对蓝光目录常给 0，这里在本容器能访问路径时按文件求和。"""
    path = str(path or "").strip()
    if not path or "\0" in path:
        return 0

    now = time.monotonic()
    cached = _path_size_cache.get(path)
    if cached and now - cached[0] < _PATH_SIZE_CACHE_TTL:
        return cached[1]

    total = 0
    try:
        if os.path.isfile(path):
            total = _file_size_with_strm_target(path, set())
        elif os.path.isdir(path):
            top_level_strm_size = _top_level_strm_targets_size(path)
            if top_level_strm_size:
                _path_size_cache[path] = (now, top_level_strm_size)
                return top_level_strm_size

            stack = [path]
            seen_dirs: set[tuple[int, int]] = set()
            seen_files: set[tuple[int, int] | str] = set()
            while stack:
                root = stack.pop()
                try:
                    root_stat = os.stat(root)
                except OSError:
                    continue
                root_key = (root_stat.st_dev, root_stat.st_ino)
                if root_key in seen_dirs:
                    continue
                seen_dirs.add(root_key)
                try:
                    with os.scandir(root) as entries:
                        for entry in entries:
                            try:
                                if entry.is_dir(follow_symlinks=True):
                                    stack.append(entry.path)
                                elif entry.is_file(follow_symlinks=True):
                                    total += _file_size_with_strm_target(entry.path, seen_files)
                            except OSError:
                                continue
                except OSError:
                    continue
    except OSError:
        total = 0

    _path_size_cache[path] = (now, total)
    return total


def _content_range_total(value: str) -> int:
    match = re.search(r"/(\d+)\s*$", value or "")
    if not match:
        return 0
    return _positive_int(match.group(1))


async def _remote_media_url_size(url: str) -> int:
    """Resolve a remote media size without downloading the media body."""

    raw_url = str(url or "").strip()
    parsed = urlparse(raw_url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return 0

    now = time.monotonic()
    cached = _remote_size_cache.get(raw_url)
    if cached and now - cached[0] < (
        _REMOTE_SIZE_CACHE_TTL if cached[1] else _REMOTE_SIZE_FAILURE_TTL
    ):
        return cached[1]

    request_url = quote(raw_url, safe=":/?=&%#")
    headers = {
        "Accept-Encoding": "identity",
        "User-Agent": "EmbyPulse/1.0",
    }
    timeout = httpx.Timeout(
        _REMOTE_SIZE_TIMEOUT,
        connect=min(4.0, _REMOTE_SIZE_TIMEOUT),
    )
    total = 0

    try:
        async with httpx.AsyncClient(
            follow_redirects=True,
            timeout=timeout,
            trust_env=False,
        ) as client:
            try:
                response = await client.head(request_url, headers=headers)
                if response.status_code == 200:
                    total = _positive_int(response.headers.get("content-length"))
            except httpx.HTTPError:
                total = 0

            if not total:
                try:
                    async with client.stream(
                        "GET",
                        request_url,
                        headers={**headers, "Range": "bytes=0-1"},
                    ) as response:
                        if response.status_code in {200, 206}:
                            total = (
                                _content_range_total(
                                    response.headers.get("content-range", "")
                                )
                                or _positive_int(
                                    response.headers.get("content-length")
                                )
                            )
                        if total:
                            async for _chunk in response.aiter_bytes(chunk_size=1):
                                break
                except httpx.HTTPError:
                    total = 0
    except httpx.HTTPError:
        total = 0

    _remote_size_cache[raw_url] = (now, total)
    return total


async def _fill_remote_media_version_sizes(versions: list[dict]) -> None:
    targets = [
        version
        for version in versions
        if isinstance(version, dict)
        and not _positive_int(version.get("size_bytes"))
        and str(version.get("path") or "").startswith(("http://", "https://"))
    ]
    if not targets:
        return

    semaphore = asyncio.Semaphore(_REMOTE_SIZE_CONCURRENCY)

    async def fill_one(version: dict) -> None:
        async with semaphore:
            size = await _remote_media_url_size(str(version.get("path") or ""))
        if size:
            version["size_bytes"] = size
            version["size_source"] = "remote_http"

    await asyncio.gather(*(fill_one(version) for version in targets))


def _read_strm_target(path: str) -> str:
    if not path.lower().endswith(".strm"):
        return ""
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as file:
            text = file.read(_STRM_READ_LIMIT)
    except OSError:
        return ""
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        parsed = urlparse(line)
        if parsed.scheme in {"http", "https", "rtsp", "rtmp", "magnet"}:
            return ""
        if parsed.scheme == "file":
            return unquote(parsed.path or "")
        if parsed.scheme and len(parsed.scheme) > 1:
            return ""
        return line
    return ""


def _file_identity(path: str) -> tuple[int, int] | str:
    try:
        stat = os.stat(path)
        return (stat.st_dev, stat.st_ino)
    except OSError:
        return os.path.realpath(path)


def _file_size_with_strm_target(path: str, seen_files: set[tuple[int, int] | str]) -> int:
    target = _read_strm_target(path)
    media_path = target if target and os.path.exists(target) else path
    identity = _file_identity(media_path)
    if identity in seen_files:
        return 0
    seen_files.add(identity)
    try:
        if os.path.isdir(media_path):
            return _local_media_path_size(media_path)
        return os.path.getsize(media_path)
    except OSError:
        return 0


def _top_level_strm_targets_size(path: str) -> int:
    total = 0
    seen_files: set[tuple[int, int] | str] = set()
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                try:
                    if not entry.is_file(follow_symlinks=True) or not entry.name.lower().endswith(".strm"):
                        continue
                    target = _read_strm_target(entry.path)
                    if target and os.path.exists(target):
                        total += _file_size_with_strm_target(target, seen_files)
                except OSError:
                    continue
    except OSError:
        return 0
    return total


async def _resolve_current_size_bytes(current: dict, item: dict, source: dict) -> int:
    size = (
        _positive_int(source.get("Size") if source else 0)
        or _positive_int(item.get("Size") if item else 0)
        or _positive_int(current.get("size_bytes"))
    )
    if size:
        return size

    path = str(
        (source or {}).get("Path")
        or (item or {}).get("Path")
        or current.get("path")
        or ""
    )
    if not path:
        return 0
    local_size = await asyncio.to_thread(_local_media_path_size, path)
    if local_size:
        return local_size
    return await _remote_media_url_size(path)


async def _hydrate_current_quality_from_emby(
    current: dict,
    emby: EmbyClient | None = None,
) -> dict:
    """缺关键质量字段时，尝试从 Emby 实时拉取媒体流信息。"""
    owns_client = emby is None
    client = emby or EmbyClient()
    try:
        return await _hydrate_current_quality_with_client(current, client)
    finally:
        if owns_client:
            await client.close()


async def _hydrate_current_quality_with_client(
    current: dict,
    emby: EmbyClient,
) -> dict:
    emby_id = str(current.get("emby_id") or "").strip()
    if not emby_id:
        return current

    try:
        item = await emby.get_item(
            emby_id,
            fields="MediaSources,Path,MediaStreams,ProviderIds,ProductionYear,DateCreated,MediaSourceCount,ChildCount,Size,Container,OriginalTitle,SortName"
        )
        if not item:
            current["emby_missing"] = True
            return current
    except Exception as exc:
        logger.warning("[Subscribe] hydrate current quality failed for %s: %s", emby_id, exc)
        return current

    current["metadata_source"] = "emby"
    current["name"] = item.get("Name") or current.get("name") or ""
    if item.get("ProductionYear") and not current.get("year"):
        current["year"] = item.get("ProductionYear")
    if item.get("Path") and not current.get("path"):
        current["path"] = item.get("Path")
    if item.get("ProviderIds") and not current.get("provider_ids"):
        current["provider_ids"] = item.get("ProviderIds")

    if str(item.get("Type") or "") in {"Series", "Season"}:
        # Emby returns 500 for PlaybackInfo on Series/Season containers. Sample
        # the first episode instead so quality hydration still gets real streams.
        try:
            episode_page = await emby.get_items(
                include_types="Episode",
                fields="MediaSources,Path,MediaStreams,ProviderIds,ProductionYear,DateCreated,Size,Container",
                start_index=0,
                limit=1,
                parent_id=emby_id,
            )
        except Exception as exc:
            logger.warning("[Subscribe] episode probe failed for %s: %s", emby_id, exc)
            episode_page = None
        episodes = (episode_page or {}).get("Items") or []
        if not episodes:
            current["emby_container_without_episode"] = True
            return current
        item = episodes[0]
        emby_id = str(item.get("Id") or "").strip()
        current["emby_probe_item_id"] = emby_id
        if not emby_id:
            return current

    item_sources = [source for source in (item.get("MediaSources") or []) if isinstance(source, dict)]
    source_pool = list(item_sources)
    source, video_stream = _pick_video_stream(source_pool)
    if not source and source_pool:
        source = source_pool[0]
    if not video_stream:
        video_stream = next(
            (
                stream
                for stream in (item.get("MediaStreams") or [])
                if str(stream.get("Type") or "").lower() == "video"
            ),
            None,
        )
    if not source and video_stream:
        source = item

    source_size = _positive_int(source.get("Size") if source else 0)
    item_size = _positive_int(item.get("Size") if item else 0)
    cached_size = _positive_int(current.get("size_bytes"))
    source_path_hint = str(
        (source or {}).get("Path")
        or item.get("Path")
        or current.get("path")
        or ""
    )
    is_remote_source = source_path_hint.startswith(("http://", "https://"))
    remote_metadata_values = (
        str((source or {}).get("Name") or ""),
        source_path_hint,
        str(current.get("path") or ""),
    )
    remote_metadata_ready = bool(
        is_remote_source
        and any(parse_filename_resolution(value) for value in remote_metadata_values)
        and any(parse_filename_codec(value) for value in remote_metadata_values)
    )
    if (
        not video_stream or not (source_size or item_size or cached_size)
    ) and not remote_metadata_ready:
        try:
            playback = await emby.get_playback_info(emby_id)
        except Exception as exc:
            logger.warning("[Subscribe] playback probe failed for %s: %s", emby_id, exc)
            playback = None
        playback_sources = (playback or {}).get("MediaSources") or []
        playback_source, playback_stream = _pick_video_stream(playback_sources)
        if playback_source:
            source = playback_source
            current["metadata_source"] = "emby_playback"
        if playback_sources:
            source_pool = _merge_media_source_pool(source_pool, playback_sources)
            selected_source, selected_stream = _pick_video_stream(source_pool)
            if selected_source:
                source = selected_source
            elif not source and source_pool:
                source = source_pool[0]
            if selected_stream:
                video_stream = selected_stream
    if not source and source_pool:
        source = source_pool[0]
    if not source and item:
        source = item

    if source:
        current["media_source_name"] = source.get("Name") or current.get("media_source_name") or ""
        current["container"] = source.get("Container") or current.get("container") or ""
        source_path = source.get("Path") or item.get("Path") or current.get("path") or ""
        if source_path:
            current["path"] = source_path

    size = await _resolve_current_size_bytes(current, item, source)
    if size:
        current["size_bytes"] = size
        if _positive_int(source.get("Size") if source else 0) or _positive_int(item.get("Size")):
            current["size_source"] = "emby"
        else:
            current["size_source"] = "filesystem"

    if video_stream:
        width = int(video_stream.get("Width") or 0)
        height = int(video_stream.get("Height") or 0)
        if width > 0 and height > 0:
            current["resolution"] = _resolution_label(width, height)
        codec = video_stream.get("Codec") or ""
        if codec:
            current["video_codec"] = codec
        video_range = video_stream.get("VideoRange") or ""
        if video_range:
            current["video_range"] = video_range

    if source or video_stream:
        score_input = dict(current)
        score_input["Path"] = current.get("path") or ""
        score_input["MediaSources"] = [source] if source else []
        current["quality_score"] = calculate_quality_score(score_input)

    version_sources = source_pool or ([source] if source else [])
    current["versions"] = await _build_current_media_versions(
        current,
        item,
        version_sources,
        source or {},
    )
    current["media_source_count"] = max(
        len(current["versions"]),
        _positive_int(item.get("MediaSourceCount")),
        len(item_sources),
    )
    current["versions_verified"] = True

    if _is_bluray_directory(current) and not video_stream and not current.get("size_bytes"):
        current["metadata_note"] = "Emby 元数据：蓝光目录未提供视频流/大小"

    return current


def _normalise_current_quality_fields(current: dict) -> dict:
    """Use stored fields and filenames before considering a live Emby lookup."""

    path = current.get("path", "")
    parsed_res = parse_filename_resolution(path)
    if parsed_res and _is_strm_file(path):
        current["resolution"] = _resolution_label(*parsed_res)
    if not current.get("video_codec"):
        codec = parse_filename_codec(path)
        if codec:
            current["video_codec"] = codec
    if not current.get("video_range"):
        video_range = parse_filename_video_range(path)
        if video_range:
            current["video_range"] = video_range
    if (
        not current.get("resolution")
        or current.get("resolution") == "0x0"
    ) and _is_bluray_directory(current):
        current["resolution"] = "蓝光目录"
    if not current.get("video_codec") and _is_bluray_directory(current):
        current["video_codec"] = "原盘目录"
    if not current.get("size_bytes"):
        current["size_bytes"] = 0
    if (
        _is_bluray_directory(current)
        and not current.get("metadata_note")
        and not current.get("size_bytes")
    ):
        current["metadata_note"] = "Emby 元数据：蓝光目录未提供视频流/大小"
    versions = current.get("versions")
    if isinstance(versions, list):
        current["versions"] = [
            _normalise_media_version_fields(version)
            for version in versions
            if isinstance(version, dict)
        ]
        current["media_source_count"] = max(
            _positive_int(current.get("media_source_count")),
            len(current["versions"]),
        )
    return current


def _current_quality_needs_emby_hydration(current: dict) -> bool:
    """Only old/incomplete review rows should block on a live Emby lookup."""

    if not str(current.get("emby_id") or "").strip():
        return False
    if current.get("emby_missing"):
        return False
    resolution = str(current.get("resolution") or "").strip()
    codec = str(current.get("video_codec") or "").strip()
    has_resolution = bool(resolution and resolution != "0x0")
    has_identity = bool(current.get("path") or current.get("name"))
    size_bytes = _positive_int(current.get("size_bytes"))
    is_strm = _is_strm_file(str(current.get("path") or "")) or "strm" in str(current.get("container") or "").lower()
    has_versions = isinstance(current.get("versions"), list) and bool(current.get("versions"))
    versions_verified = current.get("versions_verified") is True
    return (
        not (has_resolution and codec and has_identity)
        or (is_strm and not size_bytes)
        or not has_versions
        or not versions_verified
    )


async def _normalise_current_quality_for_display(review: dict) -> dict:
    """修正审核卡片里的当前质量，兼容旧缓存、STRM 与蓝光目录条目。"""
    current = dict((review.get("current_quality") or {}))
    if not current.get("emby_id") and review.get("item_id"):
        current["emby_id"] = str(review.get("item_id") or "")
    current = _normalise_current_quality_fields(current)
    if _current_quality_needs_emby_hydration(current):
        current = await _hydrate_current_quality_from_emby(current)
        current = _normalise_current_quality_fields(current)
    review = dict(review)
    review["current_quality"] = current
    return review


async def _ensure_current_quality(item: dict) -> dict:
    """Hydrate incomplete current media info before size or upgrade decisions."""
    current = dict(item or {})
    if not current.get("emby_id") and current.get("item_id"):
        current["emby_id"] = str(current.get("item_id") or "")
    current = _normalise_current_quality_fields(current)
    if _current_quality_needs_emby_hydration(current):
        current = await _hydrate_current_quality_from_emby(current)
        current = _normalise_current_quality_fields(current)
    return current


async def _normalise_reviews_for_display(reviews: list[dict]) -> list[dict]:
    """Return cached review data immediately and hydrate legacy rows in background."""

    if not reviews:
        return []

    normalised: list[dict] = []
    pending_hydration: dict[str, dict] = {}
    for review in reviews:
        current = dict(review.get("current_quality") or {})
        if not current.get("emby_id") and review.get("item_id"):
            current["emby_id"] = str(review.get("item_id") or "")
        current = _normalise_current_quality_fields(current)
        emby_id = str(current.get("emby_id") or "").strip()
        cache_hit, cached = _get_review_hydration_cache(emby_id)
        if cache_hit:
            current = _merge_hydrated_current(current, cached)
            current = _normalise_current_quality_fields(current)
        elif _current_quality_needs_emby_hydration(current):
            pending_hydration.setdefault(emby_id, current)
        result = dict(review)
        result["current_quality"] = current
        normalised.append(result)

    _schedule_review_hydration(list(pending_hydration.items()))
    return normalised


def _get_review_hydration_cache(emby_id: str) -> tuple[bool, dict]:
    if not emby_id:
        return False, {}
    cached = _review_hydration_cache.get(emby_id)
    if cached is None:
        return False, {}
    expires_at, current = cached
    if expires_at <= time.monotonic():
        _review_hydration_cache.pop(emby_id, None)
        return False, {}
    return True, dict(current)


def _merge_hydrated_current(current: dict, cached: dict) -> dict:
    merged = dict(current)
    empty_values = (None, "", 0, "0x0", [], {})
    for key, value in cached.items():
        if value in empty_values:
            continue
        if key in _REVIEW_HYDRATION_REPLACE_KEYS or key not in merged or merged.get(key) in empty_values:
            merged[key] = value
    return merged


async def _hydrate_review_cache_batch(entries: list[tuple[str, dict]]) -> None:
    if not entries:
        return

    emby = EmbyClient()
    semaphore = asyncio.Semaphore(_REVIEW_HYDRATE_CONCURRENCY)

    async def hydrate_one(emby_id: str, current: dict) -> None:
        async with semaphore:
            try:
                hydrated = await asyncio.wait_for(
                    _hydrate_current_quality_with_client(
                        dict(current),
                        emby,
                    ),
                    timeout=_REVIEW_HYDRATE_TIMEOUT,
                )
                hydrated = _normalise_current_quality_fields(hydrated)
                complete = not _current_quality_needs_emby_hydration(
                    hydrated
                )
                ttl = (
                    _REVIEW_HYDRATE_CACHE_TTL
                    if complete
                    else _REVIEW_HYDRATE_FAILURE_TTL
                )
            except Exception as exc:
                logger.warning(
                    "[Subscribe] background review hydration failed for %s: %s",
                    emby_id,
                    type(exc).__name__,
                )
                hydrated = {}
                ttl = _REVIEW_HYDRATE_FAILURE_TTL
            _review_hydration_cache[emby_id] = (
                time.monotonic() + ttl,
                dict(hydrated),
            )

    try:
        await asyncio.gather(
            *(hydrate_one(emby_id, current) for emby_id, current in entries)
        )
    finally:
        await emby.close()


def _schedule_review_hydration(entries: list[tuple[str, dict]]) -> None:
    """Schedule one bounded enrichment batch without delaying the HTTP response."""

    global _review_hydration_task
    if not entries:
        return
    if _review_hydration_task and not _review_hydration_task.done():
        return

    task = asyncio.create_task(_hydrate_review_cache_batch(entries))
    _review_hydration_task = task

    def finish(done: asyncio.Task) -> None:
        global _review_hydration_task
        try:
            done.result()
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.warning(
                "[Subscribe] background review hydration batch failed",
                exc_info=True,
            )
        finally:
            if _review_hydration_task is done:
                _review_hydration_task = None

    task.add_done_callback(finish)


def _candidate_height(res: dict) -> int:
    """提取搜索结果高度，字段缺失时回退标题。"""
    return (
        _extract_height(_extract_quality(res))
        or _extract_height(str(res.get("title") or ""))
        or _extract_height(str(res.get("name") or ""))
    )


def _current_height(item: dict) -> int:
    """提取当前媒体高度，缓存字段缺失时回退文件名。"""
    path = item.get("path", "")
    parsed_res = parse_filename_resolution(path)
    if parsed_res and _is_strm_file(path):
        return parsed_res[1]
    return _height_from_resolution(item.get("resolution", "")) or (parsed_res[1] if parsed_res else 0)


def _current_codec(item: dict) -> str:
    """提取当前媒体编码，兼容 STRM 仅文件名有编码的情况。"""
    return _normalise_codec(item.get("video_codec", "")) or _normalise_codec(item.get("path", ""))


def _current_video_range(item: dict) -> str:
    """提取当前媒体 HDR/SDR 标记。"""
    return _normalise_video_range(item.get("video_range", "")) or _normalise_video_range(item.get("path", ""))


def _extract_fps(text: str) -> int:
    """从标题/文件名中提取 fps；未知返回 0。"""
    m = re.search(r"(?<!\d)([1-9]\d{1,2})\s*(?:fps|帧)", (text or "").lower())
    if not m:
        return 0
    try:
        return int(m.group(1))
    except ValueError:
        return 0


def _candidate_fps(res: dict) -> int:
    """提取搜索结果帧率。"""
    raw = res.get("_raw") or {}
    meta = raw.get("meta_info") if isinstance(raw, dict) else {}
    fps = meta.get("fps") if isinstance(meta, dict) else None
    try:
        if fps:
            return int(fps)
    except (TypeError, ValueError):
        pass
    return _extract_fps(" ".join([
        str(res.get("title") or ""),
        str(res.get("name") or ""),
        str(res.get("description") or ""),
        str(res.get("remark") or ""),
    ]))


def _current_is_remux(item: dict) -> bool:
    return "remux" in (item.get("path") or "").lower()


def _result_size_bytes(res: dict) -> int:
    """提取搜索结果大小，支持 MP size 和 HDHive share_size。"""
    size = res.get("size")
    if isinstance(size, (int, float)) and size > 0:
        return int(size)
    text = str(res.get("share_size") or "")
    m = re.search(r"(\d+(?:\.\d+)?)\s*(tb|gb|mb|kb)", text, re.I)
    if not m:
        return 0
    value = float(m.group(1))
    unit = m.group(2).lower()
    multipliers = {"tb": 1024**4, "gb": 1024**3, "mb": 1024**2, "kb": 1024}
    return int(value * multipliers.get(unit, 1))


def _is_smaller_than_current(item: dict, res: dict) -> bool:
    """候选资源体积小于当前文件时过滤；Remux 和 1080p 升 4K 例外。"""
    cur_size = int(item.get("size_bytes", 0) or 0)
    new_size = _result_size_bytes(res)
    if not (cur_size and new_size and new_size < cur_size):
        return False
    if _is_remux(res):
        return False
    cur_h = _current_height(item)
    if 1000 <= cur_h < 2000 and _is_4k(res):
        return False
    return True


def _is_meaningful_upgrade(item: dict, res: dict) -> bool:
    """
    判断搜索结果是否明确优于当前版本。
    目标清晰度达标只代表“可用”，这里避免 2160p/H265 → 2160p/H265 这类同质结果进入审核。
    """
    if _is_smaller_than_current(item, res):
        return False

    cur_h = _current_height(item)
    new_h = _candidate_height(res)
    if cur_h and new_h:
        if new_h < cur_h:
            return False
        if new_h > cur_h:
            return True
    elif new_h and not cur_h:
        return True

    codec_rank = {"mpeg2": 1, "mpeg4": 1, "vc1": 1, "h264": 2, "hevc": 3, "av1": 4}
    cur_codec = _current_codec(item)
    new_codec = _get_video_codec(res)
    cur_codec_rank = codec_rank.get(cur_codec, 0)
    new_codec_rank = codec_rank.get(new_codec, 0)
    if cur_codec and new_codec and new_codec_rank < cur_codec_rank:
        return False
    if new_codec and new_codec_rank > cur_codec_rank:
        return True

    hdr_rank = {"sdr": 1, "hdr": 2, "dolby_vision": 3}
    cur_hdr = _current_video_range(item) or "sdr"
    new_hdr = _get_video_range(res)
    if new_hdr and hdr_rank.get(new_hdr, 0) > hdr_rank.get(cur_hdr, 1):
        return True

    if _is_remux(res) and not _current_is_remux(item):
        return True

    cur_size = int(item.get("size_bytes", 0) or 0)
    new_size = _result_size_bytes(res)
    if cur_size and new_size and new_size >= cur_size * 1.2:
        return True

    cur_fps = _extract_fps(item.get("path", ""))
    new_fps = _candidate_fps(res)
    if cur_fps and new_fps and new_fps > cur_fps:
        return True

    return False


def _norm_imdb_id(value: str) -> str:
    """标准化 IMDb ID。"""
    value = (value or "").strip().lower()
    return value if value.startswith("tt") else ""


def _candidate_identity_text(res: dict) -> str:
    """拼接候选的身份字段，供剧集包/合集形态判断使用。

    搜索源对同一资源使用的字段不完全一致：MP 常放在 ``title``，其它源
    可能把说明放在 ``description``、``remark`` 或标签里。只读取候选自身
    的展示元数据，不扫描链接、站点名和文件路径，避免把来源站名称误判为
    合集。
    """
    values: list[str] = []
    for key in (
        "title",
        "name",
        "description",
        "remark",
        "labels",
        "subtitle",
        "resource_name",
        "resource_title",
        "share_name",
    ):
        value = res.get(key)
        if isinstance(value, (list, tuple, set)):
            values.extend(str(part) for part in value if part)
        elif value:
            values.append(str(value))

    # 少数搜索源把原始标题放进一层 raw/metadata；只取相同的文字字段，
    # 不递归任意对象，避免将 URL 或站点内部标记带入过滤条件。
    for container_key in ("raw", "metadata"):
        container = res.get(container_key)
        if not isinstance(container, dict):
            continue
        for key in (
            "title",
            "name",
            "description",
            "remark",
            "labels",
            "subtitle",
            "resource_name",
            "resource_title",
            "share_name",
        ):
            value = container.get(key)
            if isinstance(value, (list, tuple, set)):
                values.extend(str(part) for part in value if part)
            elif value:
                values.append(str(value))

    return " ".join(values).strip().lower()


def _collection_filter_reason(res: dict) -> str | None:
    """返回候选被判为剧集包/电影合集的原因。"""
    text = _candidate_identity_text(res)
    if not text:
        return None

    # 保留原有的剧集误匹配保护，并补充跨季、全集等常见写法。
    if re.search(r"\bs\d{1,2}\s*(?:[-~–—]\s*s?\d{1,2})?\b", text):
        return "season-pack"
    if re.search(r"\bseason\s*\d+(?:\s*[-~–—]\s*\d+)?\b", text):
        return "season-pack"
    if re.search(r"第\s*[0-9一二三四五六七八九十百]+\s*(?:[-~至到]\s*[0-9一二三四五六七八九十百]+\s*)?季", text):
        return "season-pack"
    if re.search(r"(?:全|[0-9一二三四五六七八九十百]+\s*)季\s*(?:全集|全套)?", text):
        return "season-pack"

    # 只匹配明确表示整套资源的词组；不把单独的 Collection 当作过滤条件，
    # 以免误伤片名本身就是 The Collection 的正常电影。
    chinese_collection = r"(?:合集|全集|全系列|系列合集|电影合集|影片合集|全套|全作|整套)"
    english_collection = (
        r"(?:box\s*set|complete\s+(?:collection|series|set|saga|franchise)|"
        r"full\s+(?:collection|series|set|saga|franchise)|"
        r"(?:movie|film)\s+(?:collection|set|pack)|"
        r"(?:collection|series)\s+pack|franchise\s+collection|batch)"
    )
    if re.search(chinese_collection, text) or re.search(english_collection, text):
        return "collection"
    return None


def _looks_like_series_pack(res: dict) -> bool:
    """Movie 搜索结果里出现剧集包或明确合集标记时视为形态错配。"""
    return _collection_filter_reason(res) is not None


def _identity_matches(item: dict, res: dict) -> bool:
    """用外部 ID 和条目形态做保守匹配，避免同名错配。"""
    item_imdb = _norm_imdb_id(item.get("imdb_id", ""))
    result_imdb = _norm_imdb_id(res.get("imdbid", ""))
    if item_imdb and result_imdb and item_imdb != result_imdb:
        return False
    if item.get("type") == "Movie" and _looks_like_series_pack(res):
        return False
    return True


def _is_movie_collection_review(review: dict) -> bool:
    """判断历史待审核项是否是电影合集错配，供列表端隐藏旧脏数据。"""
    current = review.get("current_quality") or {}
    item_type = str(current.get("type") or current.get("Type") or "").strip().lower()
    if item_type not in {"movie", "film"}:
        return False
    return _collection_filter_reason(review.get("search_result") or {}) is not None


def _is_remux(res: dict) -> bool:
    """检测搜索结果是否为 Remux 版本"""
    # HDHive: source[] 含 "Remux"
    sources = res.get("source") or []
    if isinstance(sources, list) and any("remux" in s.lower() for s in sources):
        return True
    # MP / 通用: title 含 "Remux"
    title = (res.get("title") or res.get("name") or "").lower()
    if "remux" in title:
        return True
    return False


def _is_4k(res: dict) -> bool:
    """检测搜索结果是否为 4K 分辨率"""
    q = _extract_quality(res)
    return _extract_height(q) >= 2160


def _has_subtitle(res: dict) -> bool:
    """检测搜索结果是否含字幕"""
    # HDHive
    if res.get("subtitle_language") or res.get("subtitle_type"):
        return True
    # MP
    subtitle = res.get("subtitle") or ""
    if subtitle and subtitle.lower() not in ("", "none", "false", "0"):
        return True
    return False


def _rule_prefer_order(rule: dict) -> list[str]:
    prefer_order = [
        pref
        for pref in (rule.get("prefer_order") or [])
        if pref in {"remux", "4k", "subtitle"}
    ]
    if prefer_order:
        return prefer_order
    return [
        pref
        for pref, enabled in (
            ("remux", rule.get("prefer_remux")),
            ("4k", rule.get("prefer_4k")),
            ("subtitle", rule.get("prefer_subtitle")),
        )
        if enabled
    ]


def _candidate_sort_key(rule: dict, result: dict) -> tuple[int, ...]:
    """生成可持久化的候选排名；数值越小越优。"""
    score: list[int] = []
    for pref in _rule_prefer_order(rule):
        if pref == "remux":
            score.append(0 if _is_remux(result) else 1)
        elif pref == "4k":
            score.append(0 if _is_4k(result) else 1)
        elif pref == "subtitle":
            score.append(0 if _has_subtitle(result) else 1)

    target_codec = str(rule.get("target_codec") or "").lower()
    if target_codec:
        result_codec = _get_video_codec(result)
        score.append(0 if result_codec == target_codec else (1 if result_codec else 2))

    target_hdr = str(rule.get("target_hdr") or "").lower()
    if target_hdr:
        result_hdr = _get_video_range(result)
        score.append(0 if result_hdr == target_hdr else (1 if result_hdr else 2))

    source_label = str(result.get("_source_label") or "")
    source_priority = str(rule.get("source_priority") or "hdhive")
    score.append(0 if source_label == source_priority else 1)
    try:
        seeders = int(result.get("seeders", 0) or 0) if source_label == "moviepilot" else 0
    except (TypeError, ValueError):
        seeders = 0
    score.append(-seeders)
    return tuple(score)


async def reconcile_pending_reviews() -> int:
    """按当前规则排序清理历史待审核重复项。"""
    reviews = await list_subscribe_reviews("pending")
    if not reviews:
        return 0
    rules = {rule.get("id", ""): rule for rule in await list_subscribe_rules()}
    metadata = []
    for review in reviews:
        result = dict(review.get("search_result") or {})
        if not result.get("_source_label"):
            result["_source_label"] = review.get("source", "")
        current_quality = review.get("current_quality") or {}
        metadata.append({
            "id": review.get("id"),
            "media_key": build_subscribe_media_key(
                current_quality,
                review.get("item_name", ""),
                review.get("item_id", ""),
            ),
            "candidate_rank": list(_candidate_sort_key(rules.get(review.get("rule_id"), {}), result)),
        })
    return await reconcile_pending_subscribe_reviews(metadata)


async def _verify_emby_item_ids(item_ids: list[str]) -> dict[str, bool | None]:
    """批量检查 Emby 条目，限制并发并复用同一个客户端。"""
    unique_ids = list(dict.fromkeys(str(item_id or "").strip() for item_id in item_ids))
    unique_ids = [item_id for item_id in unique_ids if item_id]
    if not unique_ids:
        return {}

    emby = EmbyClient()
    semaphore = asyncio.Semaphore(_STALE_REVIEW_PRUNE_CONCURRENCY)

    async def verify(item_id: str) -> tuple[str, bool | None]:
        async with semaphore:
            try:
                return item_id, await emby.item_exists(item_id)
            except Exception as e:
                logger.warning("[Subscribe] Emby 条目 %s 校验异常: %s", item_id, e)
                return item_id, None

    try:
        return dict(await asyncio.gather(*(verify(item_id) for item_id in unique_ids)))
    finally:
        await emby.close()


async def prune_stale_pending_reviews(force: bool = False) -> int:
    """清理 Emby 已明确返回 404 的待审核记录；连接异常时保留记录。"""
    global _stale_review_prune_last_run

    now = time.monotonic()
    if not force and now - _stale_review_prune_last_run < _STALE_REVIEW_PRUNE_TTL:
        return 0

    async with _stale_review_prune_lock:
        now = time.monotonic()
        if not force and now - _stale_review_prune_last_run < _STALE_REVIEW_PRUNE_TTL:
            return 0

        try:
            reviews = await list_subscribe_reviews("pending")
            existence = await _verify_emby_item_ids([
                review.get("item_id", "") for review in reviews
            ])
            semaphore = asyncio.Semaphore(_REVIEW_HYDRATE_CONCURRENCY)

            async def hydrated_review(review: dict) -> dict:
                async with semaphore:
                    result = dict(review)
                    result["current_quality"] = await _ensure_current_quality(
                        dict(review.get("current_quality") or {})
                    )
                    return result

            hydrated_reviews = await asyncio.gather(
                *(hydrated_review(review) for review in reviews)
            )
            stale_review_ids = [
                review["id"]
                for review in hydrated_reviews
                if existence.get(str(review.get("item_id") or "").strip()) is False
            ]
            undersized_review_ids = [
                review["id"]
                for review in hydrated_reviews
                if _is_smaller_than_current(
                    review.get("current_quality") or {},
                    review.get("search_result") or {},
                )
            ]
            remove_ids = list(dict.fromkeys(stale_review_ids + undersized_review_ids))
            removed = await delete_pending_subscribe_reviews(remove_ids)
            if removed:
                logger.info(
                    "[Subscribe] 已移除 %s 条待审核记录（Emby 失效 %s，体积过小 %s）",
                    removed,
                    len(stale_review_ids),
                    len(undersized_review_ids),
                )
            return removed
        except Exception:
            logger.warning("[Subscribe] 清理失效待审核记录失败", exc_info=True)
            return 0
        finally:
            _stale_review_prune_last_run = time.monotonic()


def _schedule_stale_pending_review_prune():
    """在页面轮询时按 TTL 后台整理，避免阻塞请求或频繁访问 Emby。"""
    global _stale_review_prune_task
    if time.monotonic() - _stale_review_prune_last_run < _STALE_REVIEW_PRUNE_TTL:
        return
    if _stale_review_prune_task and not _stale_review_prune_task.done():
        return

    task = asyncio.create_task(prune_stale_pending_reviews())
    _stale_review_prune_task = task

    def finish(done: asyncio.Task):
        global _stale_review_prune_task
        try:
            done.result()
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.warning("[Subscribe] 后台整理失效待审核记录失败", exc_info=True)
        finally:
            if _stale_review_prune_task is done:
                _stale_review_prune_task = None

    task.add_done_callback(finish)


def _is_free_hdhive(res: dict) -> bool:
    """HDHive 自动转存只放行免费或已解锁资源，避免无人值守时消耗点数。"""
    if res.get("is_unlocked"):
        return True
    points = res.get("unlock_points")
    if points in (None, ""):
        return False
    try:
        return float(points) <= 0
    except (TypeError, ValueError):
        return False


def _format_resource_detail(res: dict, source: str = "") -> str:
    """从搜索结果构建详细文件信息字符串"""
    title = res.get("title") or res.get("name", "")
    src_label = "影巢" if source == "hdhive" else "MoviePilot"

    lines = []
    if title:
        lines.append(f"📄 {title}")

    if source == "hdhive":
        res_list = res.get("video_resolution") or []
        res_str = res_list[0] if res_list else (_extract_quality(res) or "未知")
        src_list = res.get("source") or []
        src_str = ", ".join(src_list) if src_list else "未知"
        size = _fmt_bytes(res.get("share_size", 0))
        sub_lang = res.get("subtitle_language", "")
        sub_type = res.get("subtitle_type", "")
        sub_str = ""
        if sub_lang:
            sub_str = f"{sub_lang}"
            if sub_type:
                sub_str += f" ({sub_type})"
        uploader = res.get("user", {}).get("nickname", "") if isinstance(res.get("user"), dict) else ""
        lines.append(f"🖥 {res_str} | 🔗 {src_str} | 💾 {size}")
        if sub_str:
            lines.append(f"📝 字幕: {sub_str}")
        if uploader:
            lines.append(f"👤 上传: {uploader}")
    else:
        # MP
        res_str = _fmt_quality(res)
        codec = _fmt_codec(res.get("video_codec") or "")
        size = _fmt_bytes(res.get("size", 0))
        subtitle = res.get("subtitle", "")
        lines.append(f"🖥 {res_str} | 🔧 {codec if codec != '未知' else '?'} | 💾 {size}")
        if subtitle and subtitle.lower() not in ("", "none", "false", "0"):
            lines.append(f"📝 字幕: {subtitle}")

    return "\n".join(lines) if lines else ""


def _meets_target(extracted_quality: str, target: str) -> bool:
    """检查结果质量是否达到目标。未知质量 → 纳入（可能更好）"""
    q = extracted_quality.lower()
    if not q:
        return True  # 未知质量，纳入
    t = target.lower()
    if t in ("4k", "2160p"):
        return any(k in q for k in ["2160", "4k", "uhd"])
    if t == "1080p":
        if any(k in q for k in ["2160", "4k", "uhd"]):
            return True
        return "1080" in q
    if t == "720p":
        if any(k in q for k in ["2160", "4k", "uhd", "1080"]):
            return True
        return "720" in q
    return True  # 无目标限制


# ─── Cron 调度 ───

def _cron_field_match(field: str, value: int) -> bool:
    """检查单个 cron 字段是否匹配当前值（支持 * /N N N-M N,M）"""
    field = field.strip()
    if field == "*":
        return True
    # */N
    if field.startswith("*/"):
        step = int(field[2:])
        return step > 0 and value % step == 0
    # N-M
    if "-" in field and not field.startswith("*"):
        parts = field.split("-")
        if len(parts) == 2:
            try:
                return int(parts[0]) <= value <= int(parts[1])
            except ValueError:
                return False
    # N,M,...
    if "," in field:
        return any(_cron_field_match(p, value) for p in field.split(","))
    # 精确值
    try:
        return int(field) == value
    except ValueError:
        return False


def _match_cron(expr: str) -> bool:
    """检查 5 段 cron 表达式是否匹配当前时间"""
    if not expr or not expr.strip():
        return False
    parts = expr.strip().split()
    if len(parts) != 5:
        return False
    from datetime import datetime
    now = datetime.now()
    fields = [
        (parts[0], now.minute),   # minute 0-59
        (parts[1], now.hour),     # hour   0-23
        (parts[2], now.day),      # day    1-31
        (parts[3], now.month),    # month  1-12
        (parts[4], now.weekday()),# weekday 0=Mon,6=Sun (cron: 0/7=Sun)
    ]
    # cron weekday: 0=Sun,1=Mon...6=Sat → 转成 0=Mon,1=Tue...6=Sun
    cron_wday = (now.weekday() + 1) % 7  # 0=Sun,1=Mon...6=Sat
    fields[4] = (parts[4], cron_wday)
    for f, v in fields:
        if not _cron_field_match(f, v):
            return False
    return True


_cron_scheduler_task: asyncio.Task | None = None
_cron_last_triggered: dict[str, str] = {}  # rule_id -> YYYY-MM-DD HH:MM


async def _cron_scheduler_loop():
    """后台 cron 调度主循环：每分钟检查一次所有规则的 cron 表达式"""
    global _cron_last_triggered
    logger.info("[CronScheduler] 订阅 cron 调度器已启动")
    while True:
        try:
            await resume_processing_transfer_verifications()
            rules = await list_subscribe_rules()
            now = datetime.now()
            now_key = now.strftime("%Y-%m-%d %H:%M")
            for rule in rules:
                if not rule.get("enabled", True):
                    continue
                expr = (rule.get("cron_expression") or "").strip()
                if not expr:
                    continue
                # 避免同一分钟内重复触发
                rid = rule["id"]
                if _cron_last_triggered.get(rid) == now_key:
                    continue
                if _match_cron(expr):
                    logger.info(f"[CronScheduler] 触发规则 [{rule.get('name','')}] cron={expr}")
                    _cron_last_triggered[rid] = now_key
                    if not await _start_matching([rule]):
                        logger.warning(f"[CronScheduler] 订阅任务正在运行，跳过规则 [{rule.get('name','')}]")
        except Exception as e:
            logger.warning(f"[CronScheduler] 调度异常: {e}")
        await asyncio.sleep(60)


def start_cron_scheduler():
    """启动 cron 调度器（由 main.py 调用）"""
    global _background_stopping, _cron_scheduler_task
    _background_stopping = False
    if _cron_scheduler_task is None or _cron_scheduler_task.done():
        _cron_scheduler_task = asyncio.create_task(_cron_scheduler_loop())


def stop_cron_scheduler():
    """Schedule cleanup for legacy synchronous shutdown callers."""

    try:
        asyncio.get_running_loop().create_task(shutdown_subscribe_background_tasks())
    except RuntimeError:
        # No loop remains to await. The process is already exiting.
        pass


async def shutdown_subscribe_background_tasks() -> None:
    """Cancel and await all tracked subscribe tasks during app shutdown."""

    global _background_stopping, _cron_scheduler_task
    global _stale_review_prune_task, _review_hydration_task, _matching_task
    _background_stopping = True
    tasks = {
        task
        for task in (
            _cron_scheduler_task,
            _stale_review_prune_task,
            _review_hydration_task,
            _matching_task,
            *list(_transfer_verify_tasks.values()),
            *list(_transfer_submit_tasks.values()),
        )
        if task is not None and not task.done()
    }
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    _cron_scheduler_task = None
    _stale_review_prune_task = None
    _review_hydration_task = None
    _matching_task = None
    _transfer_verify_tasks.clear()
    _transfer_submit_tasks.clear()


async def _start_matching(rules: list[dict]) -> bool:
    """Start at most one matching run and expose its state before yielding."""

    global _matching_task, _run_status
    async with _run_start_lock:
        if _background_stopping:
            return False
        if _run_status["running"] or (
            _matching_task is not None and not _matching_task.done()
        ):
            return False
        _run_status = {
            "running": True,
            "progress": 0,
            "current": "正在准备订阅匹配...",
            "total": 0,
            "processed": 0,
        }
        task = asyncio.create_task(_run_matching(rules))
        _matching_task = task

        def finish(done: asyncio.Task) -> None:
            global _matching_task
            if _matching_task is done:
                _matching_task = None

        task.add_done_callback(finish)
        return True


# ─── 规则 CRUD ───

@router.get("/rules")
async def list_rules():
    """列出所有订阅规则"""
    rules = await list_subscribe_rules()
    upgraded_counts = await count_confirmed_upgrades_by_rule()
    for rule in rules:
        rule["total_upgraded"] = upgraded_counts.get(rule.get("id", ""), 0)
    return {"status": "success", "data": rules}


@router.post("/rules")
async def create_rule(rule: SubscribeRule):
    """创建订阅规则"""
    rule.id = f"SR-{uuid.uuid4().hex[:8].upper()}"
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    rule.created_at = now
    rule.updated_at = now
    await save_subscribe_rule(rule.model_dump())
    return {"status": "success", "data": rule.model_dump()}


@router.get("/rules/{rule_id}")
async def get_rule(rule_id: str):
    """获取单个规则"""
    rule = await get_subscribe_rule(rule_id)
    if not rule:
        raise HTTPException(404, "规则不存在")
    return {"status": "success", "data": rule}


@router.put("/rules/{rule_id}")
async def update_rule(rule_id: str, payload: dict = Body(...)):
    """更新订阅规则"""
    existing = await get_subscribe_rule(rule_id)
    if not existing:
        raise HTTPException(404, "规则不存在")
    merged = dict(existing)
    merged.update(payload or {})
    merged["id"] = rule_id
    data = SubscribeRule(**merged).model_dump()
    data["id"] = rule_id
    data["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    await save_subscribe_rule(data)
    return {"status": "success", "data": data}


@router.delete("/rules/{rule_id}")
async def remove_rule(rule_id: str):
    """删除订阅规则"""
    ok = await delete_subscribe_rule(rule_id)
    if not ok:
        raise HTTPException(404, "规则不存在")
    return {"status": "success", "message": "规则已删除"}


# ─── 手动执行 ───

@router.post("/run")
async def run_subscribe(rule_id: str = ""):
    """手动触发订阅匹配"""
    rules = await list_subscribe_rules()
    if rule_id:
        rules = [r for r in rules if r["id"] == rule_id]
    rules = [r for r in rules if r.get("enabled", True)]
    if not rules:
        raise HTTPException(400, "没有启用的订阅规则")

    if not await _start_matching(rules):
        raise HTTPException(400, "已有订阅任务正在运行")
    return {"status": "success", "message": f"已启动 {len(rules)} 条规则"}


# ─── 审核列表 ───

@router.get("/reviews")
async def list_reviews(status: str = "pending"):
    """列出审核条目"""
    if status == "pending":
        _schedule_stale_pending_review_prune()
        pending_reviews = await list_subscribe_reviews("pending")
        hidden_collection_count = sum(1 for review in pending_reviews if _is_movie_collection_review(review))
        if hidden_collection_count:
            logger.info("[Subscribe] 待审核列表隐藏 %s 条电影合集/剧集包错配记录", hidden_collection_count)
        reviews = [review for review in pending_reviews if not _is_movie_collection_review(review)]
        # 正在执行的记录不隐藏，避免用户看不到实际运行中的转存/下载任务。
        reviews.extend(await list_subscribe_reviews("processing"))
        reviews.sort(key=lambda item: str(item.get("created_at") or ""), reverse=True)
    else:
        reviews = await list_subscribe_reviews(status)
    reviews = await _normalise_reviews_for_display(reviews)
    reviews = [_public_review(r) for r in reviews]
    return {"status": "success", "data": reviews}


@router.get("/reviews/count")
async def review_count():
    """待审核数量"""
    _schedule_stale_pending_review_prune()
    pending_reviews = await list_subscribe_reviews("pending")
    visible_count = sum(1 for review in pending_reviews if not _is_movie_collection_review(review))
    return {"status": "success", "data": {"pending": visible_count}}


@router.post("/reviews/{review_id}/approve")
async def approve_review(review_id: int):
    """批准审核项并执行下载/转存"""
    review = await get_subscribe_review(review_id)
    if not review:
        raise HTTPException(404, "审核项不存在或已被清空")
    if review.get("status") != "pending":
        return _review_already_handled_response(review)

    item_id = str(review.get("item_id") or "").strip()
    if item_id:
        existence = (await _verify_emby_item_ids([item_id])).get(item_id)
        if existence is False:
            await delete_pending_subscribe_reviews([review_id])
            raise HTTPException(409, "Emby 条目已不存在，待审核记录已移除")
        if existence is None:
            raise HTTPException(503, "暂时无法确认 Emby 条目状态，请稍后重试")

    action_type = review.get("action_type", "")
    if action_type == "transfer":
        submitted_at = time.time()
        result = review.get("search_result") if isinstance(review.get("search_result"), dict) else {}
        folder_info = await _resolve_review_transfer_folder(review, result)
        claimed = await claim_subscribe_review_processing(
            review_id,
            "已加入后台转存队列",
            {
                "_execution_kind": "transfer",
                "_transfer_stage": "queued",
                "_transfer_submitted_at": submitted_at,
                "_transfer_target_folder": str(folder_info["folder_id"]),
                "_transfer_target_folder_path": str(folder_info.get("path") or ""),
            },
        )
        if not claimed:
            latest = await get_subscribe_review(review_id)
            if not latest:
                raise HTTPException(404, "审核项不存在或已被清空")
            return _review_already_handled_response(latest)
        await _add_review_activity(review, "processing", "已加入后台转存队列")
        logger.info("[Subscribe] 审核项进入后台转存队列 review_id=%s item=%s", review_id, review.get("item_name", ""))
        _schedule_transfer_submission(review_id)
        return {
            "status": "success",
            "message": "已加入后台转存队列",
            "data": {"processing": True, "review_status": "processing"},
        }

    if action_type != "download":
        claimed = await claim_subscribe_review_processing(
            review_id,
            f"未知操作类型: {action_type}",
            {"_execution_kind": "unknown"},
        )
        if not claimed:
            latest = await get_subscribe_review(review_id)
            if not latest:
                raise HTTPException(404, "审核项不存在或已被清空")
            return _review_already_handled_response(latest)
        await update_subscribe_review(
            review_id,
            "failed",
            f"未知操作类型: {action_type}",
        )
        return {
            "status": "error",
            "message": f"未知操作类型: {action_type}",
        }

    claimed = await claim_subscribe_review_processing(
        review_id,
        "正在提交下载",
        {
            "_execution_kind": "download",
            "_download_stage": "submitting",
        },
    )
    if not claimed:
        latest = await get_subscribe_review(review_id)
        if not latest:
            raise HTTPException(404, "审核项不存在或已被清空")
        return _review_already_handled_response(latest)

    item_name = review.get("item_name", "")
    result = review.get("search_result", {})

    try:
        mp: MoviePilotClient | None = None
        try:
            mp = MoviePilotClient()
            torrent_url = result.get("enclosure", "")
            if not torrent_url:
                raise ValueError("无下载链接")
            # 解析 TMDB ID 以帮助 MP 识别媒体
            tmdbid = 0
            item_id = review.get("item_id", "")
            if item_id:
                try:
                    from overlay.refiner_engine.services.emby import EmbyClient
                    emby = EmbyClient()
                    try:
                        emby_item = await emby.get_item(item_id)
                        if emby_item:
                            pid = emby_item.get("ProviderIds", {})
                            tmdb_str = pid.get("Tmdb", "")
                            if tmdb_str and tmdb_str.isdigit():
                                tmdbid = int(tmdb_str)
                    finally:
                        await emby.close()
                except Exception:
                    pass
            resp = await mp.download(torrent_url, torrent_info=result, tmdbid=tmdbid)
            if not resp or not resp.get("success"):
                raise ValueError(f"下载提交失败: {resp.get('message', 'MP API 未返回成功') if resp else 'API 无响应'}")
            await update_subscribe_review(review_id, "approved", "下载已推送")
            await add_subscribe_log(review.get("rule_id", ""), review.get("rule_name", ""), "download", item_name, review.get("item_id", ""), f"审核通过 - MP 下载")
            try:
                from overlay.refiner_engine.services.telegram import _fmt_bytes
                mp_title = result.get("title", "")
                mp_size_str = _fmt_bytes(result.get("size", 0))
                parts = [f"⬇️ *MP 下载已推送*"]
                if mp_title:
                    parts.append(f"\n📦 `{mp_title[:80]}`")
                if mp_size_str and mp_size_str != "未知":
                    parts.append(f"💾 {mp_size_str}")
                tg = TelegramNotifier()
                await tg.send_message("\n".join(parts))
                await tg.close()
            except Exception:
                pass
        finally:
            if mp is not None:
                await mp.close()

        return {"status": "success", "message": "已批准并执行"}

    except Exception as e:
        await update_subscribe_review(review_id, "failed", str(e))
        return {"status": "error", "message": f"执行失败: {e}"}


@router.post("/reviews/{review_id}/reject")
async def reject_review(review_id: int):
    """拒绝审核项（仅拒绝此次结果，下次仍会搜索但排除此结果）"""
    review = await get_subscribe_review(review_id)
    if not review:
        raise HTTPException(404, "审核项不存在或已被清空")
    if review.get("status") != "pending":
        return _review_already_handled_response(review)
    await update_subscribe_review(review_id, "rejected", "用户拒绝")

    # 保存被拒绝的结果标识，下次搜索时排除
    from overlay.refiner_engine.database import add_rejected_result
    sr = review.get("search_result") or {}
    item_id = review.get("item_id", "")
    result_key = sr.get("enclosure") or sr.get("slug") or sr.get("page_url") or ""
    result_label = sr.get("title") or _extract_quality(sr) or ""
    if item_id and result_key:
        await add_rejected_result(item_id, result_key, result_label)

    return {"status": "success", "message": "已拒绝，下次跳过此结果"}


@router.post("/reviews/{review_id}/ignore")
async def ignore_review(review_id: int):
    """忽略审核项，以后不再扫描此媒体（加入该规则的忽略列表）"""
    review = await get_subscribe_review(review_id)
    if not review:
        raise HTTPException(404, "审核项不存在或已被清空")
    if review.get("status") != "pending":
        return _review_already_handled_response(review)
    rule_id = review.get("rule_id", "")
    item_id = review.get("item_id", "")
    item_name = review.get("item_name", "")
    await add_subscribe_ignore(rule_id, item_id, item_name)
    await update_subscribe_review(review_id, "ignored", "已忽略，后续不再扫描")
    return {"status": "success", "message": "已忽略"}


@router.get("/ignored")
async def list_ignored(rule_id: str = ""):
    """列出被忽略的媒体项"""
    items = await list_subscribe_ignores(rule_id)
    return {"status": "success", "data": items}


@router.delete("/ignored/{rule_id}/{item_id}")
async def unignore_item(rule_id: str, item_id: str):
    """取消忽略（恢复扫描）"""
    await remove_subscribe_ignore(rule_id, item_id)
    return {"status": "success", "message": "已取消忽略"}


@router.delete("/history/{item_id}")
async def delete_item_history(item_id: str):
    """删除指定条目的所有历史记录（日志+审核+忽略），恢复可搜索状态"""
    logs = await get_subscribe_logs_for_item(item_id)
    cleanup = {"deleted": 0, "matched": 0, "message": ""}
    if _should_cleanup_history_download_task(logs):
        mp = MoviePilotClient()
        try:
            cleanup = await mp.cleanup_history_download_tasks(
                item_name=str((logs[0] or {}).get("item_name") or "") if logs else "",
                item_id=item_id,
                logs=logs,
                delete_files=False,
            )
        except Exception as e:
            logger.exception("[Subscribe] 删除历史联动清理下载器失败: %s", item_id)
            cleanup = {"deleted": 0, "matched": 0, "message": f"下载器清理失败: {e}"}
        finally:
            await mp.close()

    result = await delete_subscribe_history(item_id)
    cleanup_message = cleanup.get("message") or ""
    suffix = f"，{cleanup_message}" if cleanup_message else ""
    return {
        "status": "success",
        "message": f"已删除 {result['logs']} 条日志、{result['reviews']} 条审核、{result['ignores']} 条忽略{suffix}",
        "data": {**result, "download_cleanup": cleanup},
    }


@router.post("/history/{item_id}/download")
async def control_history_download(item_id: str, payload: HistoryDownloadControlPayload):
    """控制本项目历史记录关联的下载器任务。"""
    action = str(payload.action or "").strip().lower()
    if action not in {"pause", "resume", "delete"}:
        raise HTTPException(status_code=400, detail="不支持的下载器操作")

    logs = await get_subscribe_logs_for_item(item_id)
    download_logs = [log for log in logs or [] if log.get("action") == "download"]
    if not download_logs:
        raise HTTPException(status_code=404, detail="未找到该条目的下载历史")

    mp = MoviePilotClient()
    try:
        result = await mp.control_history_download_tasks(
            item_name=str((download_logs[0] or {}).get("item_name") or ""),
            item_id=item_id,
            logs=download_logs,
            action=action,
            delete_files=bool(payload.delete_files),
        )
    except Exception as e:
        logger.exception("[Subscribe] 控制历史下载器任务失败: %s", item_id)
        raise HTTPException(status_code=500, detail=f"下载器操作失败: {e}") from e
    finally:
        await mp.close()

    if not result.get("success"):
        raise HTTPException(status_code=404 if not result.get("matched") else 400, detail=result.get("message") or "下载器操作失败")
    return {
        "status": "success",
        "message": result.get("message") or "下载器操作已提交",
        "data": result,
    }


@router.get("/history")
async def list_history():
    """合并历史记录：subscribe_reviews（非 pending）+ subscribe_logs（已完成动作，按 item_id 去重取最新）"""
    from overlay.refiner_engine.database import list_subscribe_logs as db_list_logs
    from overlay.refiner_engine.database import list_recent_gap_transfer_marks

    reviews = [_public_review(r) for r in await list_subscribe_reviews("history")]
    logs = await db_list_logs(limit=500)
    gap_marks = await list_recent_gap_transfer_marks(limit=200)

    # 过滤已完成动作，按 item_id 去重（保留最新一条）。
    # 缺集管理需要同时展示同一季集的解锁和下载动作，因此按 item_id + action 去重。
    completed_actions = {"download", "transfer", "auto_approved", "unlock"}
    seen_items = set()
    unique_logs = []
    for log in reversed(logs):  # reversed 使最后一条（最新）覆盖前面
        action = log.get("action")
        is_gap_log = log.get("rule_name") == "缺集管理"
        if (action in completed_actions or (is_gap_log and action == "error")) and log.get("item_id"):
            iid = log["item_id"]
            dedupe_key = f"{iid}|{action}" if is_gap_log else iid
            if dedupe_key not in seen_items:
                seen_items.add(dedupe_key)
                unique_logs.append(log)
    # unique_logs 现在是按 created_at 升序，反转一下让最新的在前面
    unique_logs.reverse()

    existing_gap_keys = {f"{log.get('item_id')}|{log.get('action')}" for log in unique_logs if log.get("rule_name") == "缺集管理"}
    for mark in gap_marks:
        season = int(mark.get("season_number") or 0)
        episodes = mark.get("episodes") or []
        episode_key = "-".join(f"{int(ep):02d}" for ep in episodes if str(ep).isdigit()) or "all"
        base_key = f"gap:name:{(mark.get('series_name') or '').strip().lower() or 'unknown'}:s{season:02d}:{episode_key}"
        status = str(mark.get("status") or "").strip().lower()
        action = "unlock" if status == "unlocked" else "transfer"
        dedupe_key = f"{base_key}|{action}"
        if dedupe_key in existing_gap_keys:
            continue
        title = (mark.get("series_name") or mark.get("resource_title") or "缺集资源").strip() or "缺集资源"
        episode_text = f"S{season:02d}"
        if episodes:
            episode_text = f"S{season:02d} " + ", ".join(f"E{int(ep):02d}" for ep in episodes[:12] if str(ep).isdigit())
        status_text = {
            "unlocked": "已解锁",
            "transferred": "已转存",
            "already_owned": "已在 115",
            "submitted": "已提交转存",
            "success": "已转存",
            "ok": "已转存",
        }.get(status, status or "已处理")
        unique_logs.append({
            "id": f"gap-mark:{mark.get('resource_key')}",
            "rule_id": "",
            "rule_name": "缺集管理",
            "action": action,
            "item_name": f"{title} {episode_text}".strip(),
            "item_id": base_key,
            "message": f"缺集影巢处理 · {episode_text} · 资源: {mark.get('resource_title') or title} · 状态: {status_text}",
            "created_at": mark.get("updated_at"),
        })

    unique_logs = await _annotate_project_download_logs(unique_logs)

    return {
        "status": "success",
        "data": {
            "reviews": reviews,
            "logs": unique_logs,
        }
    }


@router.post("/reviews/batch-approve")
async def batch_approve():
    """批量通过所有待审核项"""
    reviews = await list_subscribe_reviews("pending")
    results = {"success": 0, "processing": 0, "skipped": 0, "failed": 0, "errors": []}

    for rev in reviews:
        try:
            response = await approve_review(int(rev["id"]))
            if response.get("status") != "success":
                results["failed"] += 1
                results["errors"].append(
                    f"{rev.get('item_name','')}: {response.get('message') or '执行失败'}"
                )
                continue
            data = response.get("data") if isinstance(response.get("data"), dict) else {}
            if data.get("already_handled"):
                results["skipped"] += 1
            elif data.get("processing"):
                results["processing"] += 1
            else:
                results["success"] += 1
        except HTTPException as exc:
            results["failed"] += 1
            results["errors"].append(
                f"{rev.get('item_name','')}: {str(exc.detail or '执行失败')}"
            )
        except Exception as exc:
            results["failed"] += 1
            results["errors"].append(f"{rev.get('item_name','')}: {_exception_detail(exc)}")

    return {"status": "success", "data": results}


@router.delete("/reviews")
async def clear_reviews():
    """清空所有审核记录"""
    total = await clear_subscribe_reviews()
    return {"status": "success", "message": f"已清空 {total} 条审核记录"}


@router.get("/status")
async def subscribe_status():
    """获取订阅任务运行状态"""
    return {"status": "success", "data": _run_status}


@router.get("/logs")
async def subscribe_logs(limit: int = 50):
    """获取订阅执行日志"""
    logs = await list_subscribe_logs(limit)
    return {"status": "success", "data": logs}


# ─── 后台匹配 ───

async def _run_subscribe(rule_id: str = ""):
    """加载启用规则并执行匹配（供 TG 命令调用）；rule_id 非空时只运行指定规则"""
    rules = await list_subscribe_rules()
    if rule_id:
        rules = [r for r in rules if r["id"] == rule_id]
    rules = [r for r in rules if r.get("enabled", True)]
    if rules:
        await _start_matching(rules)


async def _run_matching(rules: list[dict]):
    """执行匹配：对每个规则扫描低质量条目 → 搜索 → 下载"""
    global _run_status
    _run_status = {"running": True, "progress": 0, "current": "", "total": 0, "processed": 0}

    emby_verifier: EmbyClient | None = None
    try:
        # 先移除已失效的 pending，避免 has_processed_item() 被旧记录短路。
        await prune_stale_pending_reviews(force=True)
        emby_verifier = EmbyClient()

        # 加载质量缓存（带时间戳）
        items, _, cache_time = await load_quality_cache()
        if not items:
            await add_subscribe_log("", "系统", "error", message="质量缓存为空，请先运行扫描")
            return

        # 检查缓存时效（1 小时内为新鲜）
        from datetime import datetime
        cache_is_fresh = True
        if cache_time:
            try:
                cached_dt = datetime.strptime(cache_time, "%Y-%m-%d %H:%M:%S")
                age_minutes = int((datetime.now() - cached_dt).total_seconds() / 60)
                if age_minutes >= 60:
                    cache_is_fresh = False
                    await add_subscribe_log("", "系统", "warn", message=f"质量缓存已超过 1 小时（{age_minutes} 分钟），建议重新扫描以获得最新数据")
            except ValueError:
                pass

        for rule in rules:
            rule_id = rule["id"]
            rule_name = rule.get("name", "未命名")
            try:
                batch_size = int(rule.get("batch_size", 20) or 20)
            except (TypeError, ValueError):
                batch_size = 20
            batch_size = max(1, min(batch_size, 1000))
            max_score = rule.get("max_score", 60)
            min_res = rule.get("min_current_resolution", "").lower()
            target_res = rule.get("target_resolution", "1080p").lower()
            source = rule.get("source", "moviepilot")
            library_ids = {str(x).strip() for x in (rule.get("library_ids") or []) if str(x).strip()}
            stale_auto_warned = False
            emby_verify_warned = False

            # 过滤符合规则的低质量条目
            ignore_ids = await get_subscribe_ignore_ids(rule_id)
            candidates = []
            rejected_ids = set()  # 记录被拒绝但可重新搜索的条目
            for item in items:
                emby_id = item.get("emby_id", "")
                if library_ids and str(item.get("library_id", "")) not in library_ids:
                    continue
                # 跳过已忽略的
                if emby_id in ignore_ids:
                    continue
                score = item.get("quality_score", 0)
                if score > max_score:
                    continue
                # 按当前分辨率过滤（仅当值有效）
                if min_res:
                    res = item.get("resolution", "0x0")
                    h = int(res.split("x")[-1]) if "x" in res else 0
                    if min_res == "720p" and h >= 720:
                        continue
                    if min_res == "1080p" and h >= 1080:
                        continue
                # 跳过已成功升级的（手动批准 + 自动审核 + 待审核中）
                emby_id = item.get("emby_id", "")
                processed = await has_processed_item(rule_id, emby_id)
                if processed == 'done':
                    continue
                if processed == 'pending_review':
                    # 已有待审核记录，无需重新搜索
                    continue
                if processed == 'submitted_download':
                    # MP 下载已提交但尚未确认媒体库升级，避免重复提交同一资源。
                    continue
                if processed == 'rejected':
                    # 被拒绝过但仍可搜索（需排除被拒绝的结果）
                    rejected_ids.add(emby_id)
                candidates.append(item)

            if not candidates:
                await add_subscribe_log(rule_id, rule_name, "skip", message="无符合条件的条目")
                continue

            # 预加载被拒绝的结果标识（用于过滤搜索结果）
            from overlay.refiner_engine.database import get_rejected_result_keys
            rejected_keys_map = {}
            for cand in candidates:
                eid = cand.get("emby_id", "")
                if eid in rejected_ids:
                    keys = await get_rejected_result_keys(eid)
                    if keys:
                        rejected_keys_map[eid] = set(keys)

            target_total = min(batch_size, len(candidates))
            effective_count = 0
            _run_status["total"] = target_total
            _run_status["processed"] = 0

            for i, item in enumerate(candidates):
                if effective_count >= batch_size:
                    break

                item_id = item.get("emby_id", "")
                item_name = item.get("name", "")
                _run_status["current"] = f"{rule_name} → {item_name}（有效 {effective_count}/{target_total}）"
                _run_status["progress"] = int(effective_count / target_total * 100) if target_total else 0
                _run_status["processed"] = effective_count

                try:
                    existence = await emby_verifier.item_exists(item_id) if item_id else None
                    if existence is False:
                        logger.info("[Subscribe] %s: Emby 条目 %s 已不存在，跳过缓存项", item_name, item_id)
                        await add_subscribe_log(
                            rule_id,
                            rule_name,
                            "stale_item",
                            item_name,
                            item_id,
                            "Emby 条目已不存在，已跳过质量缓存中的旧记录",
                        )
                        continue
                    if existence is None:
                        logger.warning("[Subscribe] %s: 无法确认 Emby 条目 %s，暂不搜索", item_name, item_id)
                        if not emby_verify_warned:
                            emby_verify_warned = True
                            await add_subscribe_log(
                                rule_id,
                                rule_name,
                                "warn",
                                item_name,
                                item_id,
                                "暂时无法确认 Emby 条目状态，本轮已保守跳过",
                            )
                        continue

                    item = await _ensure_current_quality(item)
                    item_name = item.get("name", "") or item_name

                    keyword = f"{item_name}"
                    year = item.get("year")
                    if year:
                        keyword += f" {year}"

                    results = []

                    # MP 搜索
                    if source in ("moviepilot", "both"):
                        mp = MoviePilotClient()
                        try:
                            mp_results = await mp.search(keyword)
                            for r in (mp_results or []):
                                r["_source_label"] = "moviepilot"
                            results.extend(mp_results or [])
                        except Exception as e:
                            logger.warning(f"[Subscribe] MP search failed: {e}")
                        finally:
                            await mp.close()

                    # HDHive 搜索
                    if source in ("hdhive", "both"):
                        hd = HDHiveClient()
                        try:
                            hd_results = await hd.search(
                                keyword=keyword,
                                emby_item_id=item_id,
                                media_type=_media_type_from_item(item),
                            )
                            for r in (hd_results or []):
                                r["_source_label"] = "hdhive"
                            results.extend(hd_results or [])
                        except Exception as e:
                            logger.warning(f"[Subscribe] HDHive search failed: {e}")
                        finally:
                            await hd.close()

                    # ── 按年份过滤搜索结果 ──
                    # 避免同名不同年的电影被错误匹配（如 超级奶爸 1957 ≠ Big Daddy 1999）
                    item_year = item.get("year")
                    if item_year and results:
                        before = len(results)
                        filtered = []
                        discarded = 0
                        for r in results:
                            res_year = r.get("year")
                            if not res_year:
                                # 结果无年份信息，保留（如 HDHive 结果）
                                filtered.append(r)
                            elif str(res_year) == str(item_year):
                                filtered.append(r)
                            else:
                                discarded += 1
                        if discarded:
                            logger.info(f"[Subscribe] {item_name}: 按年份过滤丢弃 {discarded}/{before} 个结果（目标年份 {item_year}）")
                            results = filtered

                    # ── 外部 ID / 形态过滤 ──
                    # 有 IMDb ID 时必须一致；电影条目排除剧集包、全集/合集等整套资源。
                    if results:
                        before = len(results)
                        shape_reasons: dict[str, int] = {}
                        if item.get("type") == "Movie":
                            for result in results:
                                reason = _collection_filter_reason(result)
                                if reason:
                                    shape_reasons[reason] = shape_reasons.get(reason, 0) + 1
                        results = [r for r in results if _identity_matches(item, r)]
                        discarded = before - len(results)
                        if discarded:
                            reason_text = ""
                            if shape_reasons:
                                reason_text = "；" + ", ".join(
                                    f"{reason} {count}"
                                    for reason, count in sorted(shape_reasons.items())
                                )
                            logger.info(
                                f"[Subscribe] {item_name}: 外部ID/形态过滤丢弃 "
                                f"{discarded}/{before} 个疑似错配结果{reason_text}"
                            )

                    # ── 排除被拒绝过的结果 ──
                    # 用户拒绝后，该条目的某些搜索结果被标记为不再命中
                    if item_id in rejected_keys_map:
                        excluded = rejected_keys_map[item_id]
                        before = len(results)
                        filtered = [r for r in results if r.get("enclosure") not in excluded and r.get("slug") not in excluded and r.get("page_url") not in excluded]
                        discarded = before - len(filtered)
                        if discarded:
                            logger.info(f"[Subscribe] {item_name}: 排除 {discarded} 个被拒绝过的结果")
                            results = filtered

                    if not results:
                        await add_subscribe_log(rule_id, rule_name, "no_match", item_name, item_id, "无搜索结果")
                        await asyncio.sleep(1.5)
                        continue

                    # 筛选满足目标的结果
                    better = []
                    # 当前条目分辨率高度（用于"更好"模式）
                    cur_h = _current_height(item)

                    # 统计各质量的计数（用于汇总日志）
                    from collections import Counter
                    quality_counts = Counter()
                    skipped = 0
                    same_quality_skipped = 0
                    smaller_size_skipped = 0
                    for r in results:
                        q = _extract_quality(r)
                        rh = _extract_height(q)
                        if target_res == "better":
                            target_ok = rh == 0 or rh > cur_h
                            if target_ok:
                                if _is_smaller_than_current(item, r):
                                    smaller_size_skipped += 1
                                elif _is_meaningful_upgrade(item, r):
                                    better.append(r)
                                    quality_counts[q or "未知"] += 1
                                else:
                                    same_quality_skipped += 1
                            else:
                                skipped += 1
                        elif _meets_target(q, target_res):
                            if _is_smaller_than_current(item, r):
                                smaller_size_skipped += 1
                            elif _is_meaningful_upgrade(item, r):
                                better.append(r)
                                quality_counts[q or "未知"] += 1
                            else:
                                same_quality_skipped += 1
                        else:
                            skipped += 1

                    # 汇总日志
                    if better:
                        summary = ", ".join(f"{q}×{c}" for q, c in quality_counts.most_common(5))
                        total_results = len(results)
                        skip_parts = []
                        if skipped:
                            skip_parts.append(f"目标不符 {skipped}")
                        if same_quality_skipped:
                            skip_parts.append(f"同质 {same_quality_skipped}")
                        if smaller_size_skipped:
                            skip_parts.append(f"体积小 {smaller_size_skipped}")
                        skip_msg = f"，跳过 {' / '.join(skip_parts)}" if skip_parts else ""
                        logger.info(
                            f"[Subscribe] {item_name}: 纳入 {len(better)}/{total_results} "
                            f"个结果 ({summary}){skip_msg}"
                        )
                    else:
                        detail_parts = []
                        if same_quality_skipped:
                            detail_parts.append(f"同质 {same_quality_skipped}")
                        if smaller_size_skipped:
                            detail_parts.append(f"体积小 {smaller_size_skipped}")
                        detail = f"，其中{' / '.join(detail_parts)}" if detail_parts else ""
                        logger.info(
                            f"[Subscribe] {item_name}: 无明确优于当前版本的目标结果 "
                            f"({target_res})（共 {len(results)} 个结果{detail}）"
                        )

                    if not better:
                        if smaller_size_skipped:
                            await add_subscribe_log(
                                rule_id,
                                rule_name,
                                "no_upgrade",
                                item_name,
                                item_id,
                                f"有 {target_res} 结果，但体积小于当前文件，已跳过",
                            )
                        elif same_quality_skipped:
                            await add_subscribe_log(
                                rule_id,
                                rule_name,
                                "no_upgrade",
                                item_name,
                                item_id,
                                f"有 {target_res} 结果，但与当前版本同质，已跳过",
                            )
                        else:
                            await add_subscribe_log(
                                rule_id,
                                rule_name,
                                "no_target",
                                item_name,
                                item_id,
                                f"无 {target_res} 以上结果",
                            )
                        await asyncio.sleep(1.5)
                        continue

                    # ── 排序：按优先级规则综合排序 ──
                    better.sort(key=lambda result: _candidate_sort_key(rule, result))
                    best = better[0]

                    # ── MP: 0 做种过滤（有替代项时禁止下载 0 做种） ──
                    if best.get("_source_label") == "moviepilot":
                        seeders = int(best.get("seeders", 0) or 0)
                        if seeders == 0:
                            # 从排序后的列表找第一个有做种的 MP 结果
                            alt_mp = next((r for r in better if r.get("_source_label") == "moviepilot" and int(r.get("seeders", 0) or 0) > 0), None)
                            if alt_mp:
                                best = alt_mp
                                logger.info(f"[Subscribe] {item_name}: 当前 MP 最佳为 0 做种，改用做种 {best.get('seeders')} 的结果")
                            else:
                                # 所有 MP 都是 0 做种，看有没有 HDHive 备选
                                alt_hd = next((r for r in better if r.get("_source_label") == "hdhive"), None)
                                if alt_hd:
                                    best = alt_hd
                                    logger.info(f"[Subscribe] {item_name}: MP 全部 0 做种，改用 HDHive 结果")

                    src = best.get("_source_label", "")
                    action_type = "download" if src == "moviepilot" else "transfer"

                    # ── 自动审核：勾选的审核条件全部满足时跳过审核直接执行 ──
                    auto_approve = rule.get("auto_approve", False)
                    if auto_approve and not cache_is_fresh:
                        auto_approve = False
                        if not stale_auto_warned:
                            stale_auto_warned = True
                            await add_subscribe_log(
                                rule_id,
                                rule_name,
                                "warn",
                                item_name,
                                item_id,
                                "质量缓存已过期，自动审核已降级为待审核",
                            )
                    auto_conditions = rule.get("auto_approve_conditions") or []

                    if auto_approve and auto_conditions and best:
                        quality_str = _extract_quality(best)
                        auto_ok = True
                        checks = []
                        for cond in auto_conditions:
                            if cond == "remux":
                                if _is_remux(best):
                                    checks.append("Remux✓")
                                else:
                                    checks.append("Remux✗"); auto_ok = False
                            elif cond == "4k":
                                if _is_4k(best):
                                    checks.append("4K✓")
                                else:
                                    checks.append("4K✗"); auto_ok = False
                            elif cond == "subtitle":
                                if _has_subtitle(best):
                                    checks.append("字幕✓")
                                else:
                                    checks.append("字幕✗"); auto_ok = False
                        if action_type == "transfer":
                            if _is_free_hdhive(best):
                                checks.append("免费/已解锁✓")
                            else:
                                checks.append("免费/已解锁✗")
                                auto_ok = False
                        if not auto_ok:
                            # 不满足条件，回退到普通审核
                            await add_subscribe_log(rule_id, rule_name, "pending_review", item_name, item_id,
                                f"自动审核条件未满足 ({', '.join(checks)})，转为待审核")
                        else:
                            checks_str = ", ".join(checks)
                            try:
                                if action_type == "download":
                                    torrent_url = best.get("enclosure", "")
                                    if not torrent_url:
                                        raise ValueError("无下载链接")
                                    tmdbid = 0
                                    try:
                                        emby = EmbyClient()
                                        try:
                                            emby_item = await emby.get_item(item_id)
                                            if emby_item:
                                                pid = emby_item.get("ProviderIds", {})
                                                tmdb_str = pid.get("Tmdb", "")
                                                if tmdb_str and tmdb_str.isdigit():
                                                    tmdbid = int(tmdb_str)
                                        finally:
                                            await emby.close()
                                    except Exception:
                                        pass
                                    mp = MoviePilotClient()
                                    try:
                                        resp = await mp.download(torrent_url, torrent_info=best, tmdbid=tmdbid)
                                        if not resp or not resp.get("success"):
                                            raise ValueError(f"下载提交失败: {resp.get('message', 'MP API 未返回成功') if resp else 'API 无响应'}")
                                    finally:
                                        await mp.close()
                                    mp_detail = _format_resource_detail(best, src)
                                    mp_seeders = best.get("seeders", 0)
                                    mp_site = best.get("site_name", "")
                                    mp_extra = []
                                    if mp_site:
                                        mp_extra.append(f"🏠 {mp_site}")
                                    if mp_seeders is not None and mp_seeders != "":
                                        mp_extra.append(f"🧲 {mp_seeders}")
                                    mp_extra_str = f" [{' '.join(mp_extra)}]" if mp_extra else ""
                                    mp_log_msg = f"🤖 自动通过 {quality_str} ({checks_str}) → MP 下载已推送{mp_extra_str}"
                                    if mp_detail:
                                        mp_log_msg += f"\n{mp_detail}"
                                    await add_subscribe_log(rule_id, rule_name, "auto_approved", item_name, item_id, mp_log_msg)
                                    tg = TelegramNotifier()
                                    try:
                                        tg_text = (
                                            f"🤖 *MP 自动下载*\n"
                                            f"\n📦 {item_name}\n"
                                            f"🎯 {quality_str} · ✅ {checks_str}\n"
                                            f"🏠 {mp_site if mp_site else '?'} · 🧲 {mp_seeders if mp_seeders is not None and mp_seeders != '' else '?'}"
                                        )
                                        if mp_detail:
                                            tg_text += f"\n{mp_detail}"
                                        await tg.send_message(tg_text)
                                    finally:
                                        await tg.close()
                                else:
                                    # transfer — 自动审核转存，若密码错误则自动重试下一个结果
                                    bad_slugs = set()
                                    transfer_ok = False
                                    transfer_pending = False
                                    transfer_detail = ""
                                    # 尝试当前 best 及后续候选
                                    transfer_candidates = [best] + [r for r in better[1:] if r.get("_source_label") == "hdhive"]
                                    for candidate in transfer_candidates:
                                        slug = _resolve_transfer_slug(candidate)
                                        if not slug or slug in bad_slugs:
                                            continue
                                        hd = HDHiveClient()
                                        try:
                                            folder_info = await _resolve_review_transfer_folder(
                                                {"current_quality": item, "search_result": candidate},
                                                candidate,
                                            )
                                            folder_id = str(folder_info["folder_id"])
                                            resp = await hd.unlock_and_transfer(slug, folder_id)
                                            if not resp:
                                                raise ValueError("转存接口无响应")
                                            data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
                                            data.setdefault("_target_folder", folder_id)
                                            if folder_info.get("path"):
                                                data.setdefault("_target_folder_path", folder_info["path"])
                                            resp["data"] = data
                                            st = resp.get("status", "")
                                            detail = resp.get("message", "转存成功")
                                            if st in ("transferred", "already_owned"):
                                                verify = await _verify_hdhive_transfer_visible(candidate, resp)
                                                if isinstance(resp, dict):
                                                    resp["cloud115_verify"] = verify
                                                if not verify.get("ok"):
                                                    if verify.get("pending"):
                                                        pending_review_id = await add_subscribe_review({
                                                            "rule_id": rule_id,
                                                            "rule_name": rule_name,
                                                            "item_id": item_id,
                                                            "item_name": item_name,
                                                            "current_quality": item,
                                                            "search_result": candidate,
                                                            "source": "hdhive",
                                                            "action_type": "transfer",
                                                            "media_key": build_subscribe_media_key(item, item_name, item_id),
                                                            "candidate_rank": list(_candidate_sort_key(rule, candidate)),
                                                            "message": "自动转存已提交，等待 115 入库确认",
                                                        })
                                                        if pending_review_id:
                                                            pending_review = await get_subscribe_review(pending_review_id)
                                                            if pending_review:
                                                                await _mark_transfer_processing(pending_review, resp, st)
                                                        transfer_ok = True
                                                        transfer_pending = True
                                                        transfer_detail = "已提交，等待 115 入库确认"
                                                        best = candidate
                                                        break
                                                    raise ValueError(verify.get("message") or "115 目标目录未确认转存文件")
                                            if st == "transferred":
                                                transfer_ok = True
                                                transfer_detail = detail
                                                best = candidate  # 更新 best 为实际成功的
                                                break
                                            elif st == "already_owned":
                                                transfer_ok = True
                                                transfer_detail = "已在 115 中"
                                                best = candidate
                                                break
                                            elif st == "password_error":
                                                bad_slugs.add(slug)
                                                logger.warning(f"[Subscribe] {item_name}: slug {slug} 密码无效，尝试下一个")
                                                continue
                                            elif st == "not_115":
                                                quark_data = _quark_unlock_data(resp)
                                                if quark_data:
                                                    review_ctx = {
                                                        "id": 0,
                                                        "rule_id": rule_id,
                                                        "rule_name": rule_name,
                                                        "item_id": item_id,
                                                        "item_name": item_name,
                                                        "current_quality": item,
                                                        "search_result": candidate,
                                                    }
                                                    quark_info = await _start_quark_review_transfer(
                                                        review_ctx, quark_data
                                                    )
                                                    transfer_ok = True
                                                    transfer_detail = (
                                                        "影巢夸克分享已提交 quark115 跨盘转存"
                                                        f"（任务 {str(quark_info.get('job_id') or '')[:8]}）"
                                                    )
                                                    best = candidate
                                                    break
                                                bad_slugs.add(slug)
                                                logger.warning(f"[Subscribe] {item_name}: slug {slug} 非 115 资源，跳过")
                                                continue
                                            else:
                                                raise ValueError(detail)
                                        finally:
                                            await hd.close()
                                    if not transfer_ok:
                                        raise ValueError("所有 HDHive 候选均转存失败")
                                    detail = transfer_detail
                                    hd_detail = _format_resource_detail(best, "hdhive")
                                    qs = _extract_quality(best)
                                    hd_log_msg = (
                                        f"🤖 自动转存 {qs} ({checks_str}) → {detail}"
                                        if transfer_pending
                                        else f"🤖 自动通过 {qs} ({checks_str}) → 115 转存 {detail}"
                                    )
                                    if hd_detail:
                                        hd_log_msg += f"\n{hd_detail}"
                                    await add_subscribe_log(
                                        rule_id,
                                        rule_name,
                                        "pending_review" if transfer_pending else "auto_approved",
                                        item_name,
                                        item_id,
                                        hd_log_msg,
                                    )
                                    tg = TelegramNotifier()
                                    try:
                                        tg_text = (
                                            f"🤖 *115 自动转存*\n"
                                            f"\n📦 {item_name}\n"
                                            f"🎯 {qs} · ✅ {checks_str}\n"
                                            f"📌 {detail}"
                                        )
                                        if hd_detail:
                                            tg_text += f"\n{hd_detail}"
                                        await tg.send_message(tg_text)
                                    finally:
                                        await tg.close()
                                effective_count += 1
                                _run_status["processed"] = effective_count
                                _run_status["progress"] = int(effective_count / target_total * 100) if target_total else 100
                                await asyncio.sleep(1.5)
                                if effective_count >= batch_size:
                                    break
                                continue  # 跳过普通审核流程
                            except Exception as e:
                                logger.warning(f"[Subscribe] 自动审核执行失败: {e}")
                                await add_subscribe_log(rule_id, rule_name, "error", item_name, item_id,
                                    f"自动审核失败: {str(e)[:80]}，转为待审核")

                    # 保存到审核列表（含自动审核失败回退的情况）
                    review_id = await add_subscribe_review({
                        "rule_id": rule_id,
                        "rule_name": rule_name,
                        "item_id": item_id,
                        "item_name": item_name,
                        "current_quality": item,
                        "search_result": best,
                        "source": src,
                        "action_type": action_type,
                        "media_key": build_subscribe_media_key(item, item_name, item_id),
                        "candidate_rank": list(_candidate_sort_key(rule, best)),
                        "message": f"找到 {_extract_quality(best)} 版本，待审核",
                    })
                    if review_id:
                        await add_subscribe_log(
                            rule_id,
                            rule_name,
                            "pending_review",
                            item_name,
                            item_id,
                            f"已加入审核列表: {_extract_quality(best)}",
                        )
                        effective_count += 1
                        _run_status["processed"] = effective_count
                        _run_status["progress"] = int(effective_count / target_total * 100) if target_total else 100
                    # TG 通知 - 新审核项（详细卡片 + 操作按钮）
                    if best and review_id:
                        try:
                            tg = TelegramNotifier()
                            try:
                                sent = await tg.send_review_card({
                                    "id": review_id,
                                    "rule_id": rule_id,
                                    "rule_name": rule_name,
                                    "item_id": item_id,
                                    "item_name": item_name,
                                    "current_quality": item,
                                    "search_result": best,
                                    "source": src,
                                    "action_type": action_type,
                                })
                                if not sent:
                                    await add_subscribe_log(
                                        rule_id, rule_name, "warn", item_name, item_id,
                                        "TG 审核卡片发送失败，请检查 Bot 权限、Chat ID 或 Telegram 网络"
                                    )
                            finally:
                                await tg.close()
                        except Exception as e:
                            logger.warning(f"[Subscribe] TG 审核通知失败: {e}")
                            await add_subscribe_log(
                                rule_id, rule_name, "warn", item_name, item_id,
                                f"TG 审核通知异常: {str(e)[:80]}"
                            )

                except Exception as e:
                    await add_subscribe_log(rule_id, rule_name, "error", item_name, item_id, str(e))

                await asyncio.sleep(2)
                if effective_count >= batch_size:
                    break

            # 更新规则 last_run
            rule["last_run"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            await save_subscribe_rule(rule)

        await add_subscribe_log("", "系统", "complete", message="订阅匹配执行完成")
        try:
            tg = TelegramNotifier()
            total_processed = _run_status.get("processed", 0)
            await tg.send_notification("scan", "📊 订阅匹配完成",
                f"处理了 {total_processed} 条媒体，新增待审核项")
            await tg.close()
        except Exception:
            pass

    except Exception as e:
        logger.exception(f"[Subscribe] 执行异常: {e}")
        await add_subscribe_log("", "系统", "error", message=f"执行异常: {e}")
    finally:
        if emby_verifier:
            await emby_verifier.close()
        _run_status = {"running": False, "progress": 100, "current": "", "total": 0, "processed": 0}
