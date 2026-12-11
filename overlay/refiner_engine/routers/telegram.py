"""Telegram 机器人 API 路由"""

from typing import Any

from fastapi import APIRouter, Request
from overlay.refiner_engine.services.telegram import TelegramNotifier

router = APIRouter(prefix="/api/refiner/telegram", tags=["Telegram"])

_NATIVE_DISPATCH_MODE = "notification_bot_dispatch"


def _native_dispatch_response(
    request: Request, *, callback_check: bool = False
) -> dict[str, Any] | None:
    """Do not compete with EmbyPulse's single Telegram getUpdates owner."""
    state = request.app.state
    mode = getattr(state, "ep_refiner_tg_mode", "")
    native_installed = getattr(state, "ep_refiner_native", "") == "installed"
    if mode != _NATIVE_DISPATCH_MODE and not native_installed:
        return None

    response: dict[str, Any] = {
        "status": "success",
        "mode": _NATIVE_DISPATCH_MODE,
        "polling": False,
        "message": "Telegram 更新由 MediaHub 主机器人统一处理",
    }
    if callback_check:
        response["checked"] = False
    else:
        response["data"] = []
    return response


@router.get("/updates")
async def get_updates(request: Request):
    """获取最近的更新（用于自动获取 Chat ID）"""
    native_response = _native_dispatch_response(request)
    if native_response is not None:
        return native_response

    tg = TelegramNotifier()
    try:
        updates = await tg.get_updates()
        result = []
        for upd in updates:
            msg = upd.get("message", upd.get("my_chat_member", {}))
            chat = msg.get("chat", {})
            if chat.get("id"):
                result.append({
                    "chat_id": chat["id"],
                    "chat_type": chat.get("type", ""),
                    "title": chat.get("title") or chat.get("first_name", "") or "",
                })
        # 去重
        seen = set()
        unique = []
        for r in result:
            key = r["chat_id"]
            if key not in seen:
                seen.add(key)
                unique.append(r)
        return {"status": "success", "data": unique}
    finally:
        await tg.close()


@router.post("/check-callbacks")
async def check_tg_callbacks(request: Request):
    """手动触发一次 TG callback 查询（用于调试）"""
    native_response = _native_dispatch_response(request, callback_check=True)
    if native_response is not None:
        return native_response

    tg = TelegramNotifier()
    try:
        await tg.check_pending_callbacks()
        return {"status": "success", "message": "已检查 TG callback"}
    finally:
        await tg.close()
