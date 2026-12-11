"""下载/转存 API - MP 下载 + 影巢转存 115"""

import json
import logging

from fastapi import APIRouter, Body, HTTPException, Query

from overlay.refiner_engine.services.moviepilot import MoviePilotClient
from overlay.refiner_engine.services.official_hdhive import (
    OFFICIAL_PENDING_STATUSES,
    RefinerHDHiveClient as HDHiveClient,
    official_job_id,
)
from overlay.refiner_engine.services.cloud115 import Cloud115Client
from overlay.refiner_official_hdhive_patch import schedule_plan_unlock_job
from overlay.hdhive_transfer_folders import resolve_hdhive_category_folder
from overlay.refiner_engine.database import (
    add_subscribe_log,
    get_upgrade_plan,
    list_upgrade_plans,
    update_upgrade_plan_status,
)

router = APIRouter(prefix="/api/refiner/download", tags=["下载/转存"])
logger = logging.getLogger(__name__)


def _plan_current_quality(plan: dict | None) -> dict:
    """解析 upgrade_plans.current_quality_json。"""
    if not plan:
        return {}
    raw = plan.get("current_quality_json") or "{}"
    try:
        return json.loads(raw) if isinstance(raw, str) else (raw or {})
    except (TypeError, json.JSONDecodeError):
        return {}


def _plan_item_name(plan: dict | None, fallback: str = "") -> str:
    current = _plan_current_quality(plan)
    return current.get("name") or fallback or (plan or {}).get("emby_item_id") or "未知条目"


def _plan_item_id(plan: dict | None) -> str:
    return (plan or {}).get("emby_item_id") or ""


async def _unlock_hdhive_resource(
    client,
    resource_id: str,
    folder_id: str,
    resource_quote: dict | None,
) -> dict | None:
    if str(getattr(client, "mode", "") or "").strip().lower() == "official":
        return await client.unlock_and_transfer(
            resource_id,
            folder_id,
            resource_quote=resource_quote,
        )
    return await client.unlock_and_transfer(resource_id, folder_id)


async def _notify_download_result(
    title: str,
    detail: str,
    *,
    dedupe_key: str = "",
) -> bool:
    """Send transfer results through the shared administrator bot.

    The legacy refiner notifier is kept only for older images that do not
    contain ``overlay.admin_notification``.  In the current 1.3.74 runtime
    this path intentionally does not consult ``REFINER_TG_NOTIFY_EVENTS``:
    that setting belongs to the old refiner-only channel and may be blank
    while the system administrator bot is enabled.
    """

    try:
        from overlay.admin_notification import send_admin_notification_async
    except Exception:
        send_admin_notification_async = None

    if callable(send_admin_notification_async):
        try:
            return bool(
                await send_admin_notification_async(
                    title,
                    detail,
                    source="refiner_transfer",
                    event="download",
                    dedupe_key=dedupe_key,
                )
            )
        except Exception:
            # Notification failures must never change the transfer result.
            logger.warning(
                "[Refiner] shared_admin_transfer_notification_failed",
                exc_info=True,
            )
            return False

    # Compatibility fallback for pre-v44 images.
    from overlay.refiner_engine.services.telegram import TelegramNotifier

    tg = TelegramNotifier()
    try:
        is_enabled = getattr(tg, "_is_event_enabled", None)
        if callable(is_enabled) and not is_enabled("download"):
            return False
        sender = getattr(tg, "send_message", None)
        if not callable(sender):
            return False
        return bool(
            await sender(
                f"⬇️ 下载/转存结果\n\n{title}\n{detail}",
                parse_mode="",
            )
        )
    finally:
        await tg.close()


@router.post("/moviepilot")
async def download_via_moviepilot(
    plan_id: str = Query(default=""),
    torrent_url: str = Query(...),
    title: str = Query(""),
    tmdbid: int = Query(default=0),
    site_name: str = Query(default=""),
    description: str = Query(default=""),
    page_url: str = Query(default=""),
    size: float = Query(default=0),
    seeders: int = Query(default=0),
):
    """通过 MoviePilot 添加下载任务（plan_id 可选，无计划时仅下载不追踪）"""
    plan = await get_upgrade_plan(plan_id) if plan_id else None
    item_id = _plan_item_id(plan)
    item_name = _plan_item_name(plan, title)

    if plan_id:
        if plan:
            await update_upgrade_plan_status(plan_id, "downloading", f"已提交下载: {title or item_name}")

    # 构建 torrent_info 用于 MP 媒体识别
    torrent_info = {
        "title": title,
        "site_name": site_name,
        "description": description,
        "page_url": page_url,
        "size": size,
        "seeders": seeders,
    }

    mp = MoviePilotClient()
    try:
        result = await mp.download(torrent_url, torrent_info=torrent_info, tmdbid=tmdbid)
        if result and result.get("success"):
            progress = f"MoviePilot 下载已提交: {title or item_name}"
            if plan_id:
                await update_upgrade_plan_status(plan_id, "done", progress)
            await add_subscribe_log(
                "",
                "手动洗版",
                "download",
                item_name,
                item_id,
                progress,
            )
            await _notify_download_result("✅ MoviePilot 下载已提交", f"条目: {item_name}\n资源: {title or '未知'}")
            return {"status": "success", "data": result}
        msg = result.get("message", "下载提交失败") if result else "API 无响应"
        raise HTTPException(500, msg)
    except HTTPException as e:
        if plan_id:
            await update_upgrade_plan_status(plan_id, "failed", str(e.detail))
        await add_subscribe_log("", "手动洗版", "error", item_name, item_id, f"MP 下载失败: {e.detail}")
        await _notify_download_result("❌ MoviePilot 下载失败", f"条目: {item_name}\n原因: {e.detail}")
        raise
    except Exception as e:
        if plan_id:
            await update_upgrade_plan_status(plan_id, "failed", str(e))
        await add_subscribe_log("", "手动洗版", "error", item_name, item_id, f"MP 下载异常: {e}")
        await _notify_download_result("❌ MoviePilot 下载异常", f"条目: {item_name}\n原因: {e}")
        raise
    finally:
        await mp.close()


@router.post("/hdhive-transfer")
async def transfer_via_hdhive(
    plan_id: str = Query(default=""),
    resource_id: str = Query(...),
    folder_id: str = Query(default=""),
    media_type: str = Query(default=""),
    resource_quote: dict | None = Body(default=None),
):
    """通过影巢解锁并转存到 115（plan_id 可选，无计划时仅转存不追踪）"""
    plan = await get_upgrade_plan(plan_id) if plan_id else None
    current_quality = _plan_current_quality(plan)
    folder_info = await resolve_hdhive_category_folder(
        media_type or current_quality.get("type"),
        explicit_folder_id=folder_id,
    )
    folder_id = str(folder_info.get("folder_id") or "").strip()
    if not folder_id:
        raise HTTPException(500, "未解析到 115 转存目录")
    item_id = _plan_item_id(plan)
    item_name = _plan_item_name(plan)
    selected_quote = dict(resource_quote) if isinstance(resource_quote, dict) else {}
    selected_quote.setdefault("slug", resource_id)
    selected_quote.setdefault("resource_url", resource_id)
    if item_name:
        selected_quote.setdefault("title", item_name)

    if plan_id:
        if plan:
            await update_upgrade_plan_status(plan_id, "transferring", "已提交转存到 115")

    hd = HDHiveClient()
    try:
        result = await _unlock_hdhive_resource(
            hd,
            resource_id,
            folder_id,
            selected_quote,
        )
        if result:
            if isinstance(result, dict):
                data = result.get("data") if isinstance(result.get("data"), dict) else {}
                data.setdefault("_target_folder", folder_id)
                if folder_info.get("path"):
                    data.setdefault("_target_folder_path", folder_info["path"])
                result["data"] = data
            status = result.get("status", "transferred")
            if status == "error":
                raise HTTPException(500, result.get("message", "转存失败"))
            if status in OFFICIAL_PENDING_STATUSES:
                job_id = official_job_id(result)
                if job_id <= 0:
                    raise HTTPException(500, "官方影巢已受理任务，但未返回任务编号")
                progress = (
                    f"[official_hdhive_job:{job_id}] "
                    f"{result.get('message') or '已加入官方影巢队列'}"
                )
                if plan_id:
                    await update_upgrade_plan_status(plan_id, "transferring", progress)
                    schedule_plan_unlock_job(plan_id, job_id)
                await add_subscribe_log(
                    "",
                    "手动洗版",
                    "processing",
                    item_name,
                    item_id,
                    f"官方影巢队列 #{job_id}: 等待解锁并转存",
                )
                await _notify_download_result(
                    "⏳ 已加入官方影巢队列",
                    f"条目: {item_name}\n任务: #{job_id}",
                )
                return {
                    "status": "success",
                    "message": result.get("message") or "已加入官方影巢队列",
                    "data": result,
                }
            if status == "already_owned":
                progress = result.get("message", "资源已在 115 中")
                if plan_id:
                    await update_upgrade_plan_status(plan_id, "done", progress)
                await add_subscribe_log("", "手动洗版", "transfer", item_name, item_id, f"影巢转存: {progress}")
                await _notify_download_result("ℹ️ 影巢资源已在 115 中", f"条目: {item_name}\n{progress}")
                return {"status": "already_owned", "message": result.get("message", "资源已在 115 中"), "data": result}
            if status == "not_115":
                raise HTTPException(400, result.get("message", "非 115 网盘资源，无法转存"))
            progress = result.get("message") or "影巢资源已转存到 115"
            if plan_id:
                await update_upgrade_plan_status(plan_id, "done", progress)
            await add_subscribe_log("", "手动洗版", "transfer", item_name, item_id, f"影巢转存: {progress}")
            await _notify_download_result("✅ 影巢转存已提交", f"条目: {item_name}\n{progress}")
            return {"status": "success", "data": result}
        raise HTTPException(500, "转存失败")
    except HTTPException as e:
        if plan_id:
            await update_upgrade_plan_status(plan_id, "failed", str(e.detail))
        await add_subscribe_log("", "手动洗版", "error", item_name, item_id, f"影巢转存失败: {e.detail}")
        await _notify_download_result("❌ 影巢转存失败", f"条目: {item_name}\n原因: {e.detail}")
        raise
    except Exception as e:
        if plan_id:
            await update_upgrade_plan_status(plan_id, "failed", str(e))
        await add_subscribe_log("", "手动洗版", "error", item_name, item_id, f"影巢转存异常: {e}")
        await _notify_download_result("❌ 影巢转存异常", f"条目: {item_name}\n原因: {e}")
        raise
    finally:
        await hd.close()


@router.post("/cloud115-offline")
async def create_offline_task(
    url: str = Query(...),
    folder_id: str = Query(default="0"),
):
    """创建 115 离线下载任务"""
    c115 = Cloud115Client()
    try:
        result = await c115.create_offline_task(url, folder_id)
        return {"status": "success", "data": result}
    finally:
        await c115.close()


@router.post("/cloud115-transfer-share")
async def transfer_from_share(
    share_url: str = Query(...),
    folder_id: str = Query(default="0"),
):
    """从 115 分享链接转存"""
    parsed = Cloud115Client.extract_share_code(share_url)
    if not parsed:
        raise HTTPException(400, "无法解析 115 分享链接")

    c115 = Cloud115Client()
    try:
        result = await c115.transfer_from_share(
            parsed["share_code"], parsed["receive_code"], folder_id
        )
        return {"status": "success", "data": result}
    finally:
        await c115.close()


@router.get("/plans")
async def list_plans(status: str = ""):
    """列出所有洗版计划"""
    plans = await list_upgrade_plans(status)
    return {"status": "success", "data": plans}


@router.get("/plans/{plan_id}")
async def get_plan(plan_id: str):
    """获取洗版计划详情"""
    plan = await get_upgrade_plan(plan_id)
    if not plan:
        raise HTTPException(404, "计划不存在")
    return {"status": "success", "data": plan}
