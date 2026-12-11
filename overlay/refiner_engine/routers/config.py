"""配置管理 API"""

from __future__ import annotations

import os
from fastapi import APIRouter, HTTPException, Body
from overlay.refiner_engine.config import settings
from overlay.refiner_engine.models.schemas import ConfigModel
from overlay.refiner_engine.bootstrap import apply_host_env_aliases, shared_settings_from_emby_pulse

router = APIRouter(prefix="/api/refiner/config", tags=["配置"])

SHARED_KEYS = (
    "emby_host",
    "emby_api_key",
    "moviepilot_url",
    "moviepilot_token",
    "proxy",
    "tg_bot_token",
    "tg_chat_id",
)

EXCLUSIVE_KEYS = (
    "exclude_library_ids",
    "scan_schedule",
    "tg_notify_events",
)

SENSITIVE_EXCLUSIVE_KEYS = frozenset()


def _format_env_line(key: str, value: object) -> str:
    text = "" if value is None else str(value)
    if "\n" in text or "\r" in text:
        raise ValueError(f"{key} 包含非法换行")
    escaped = text.replace("\\", "\\\\").replace('"', '\\"')
    return f'{key}="{escaped}"\n'


def _resolve_env_path(prefer_existing: bool = True) -> str:
    """Pick a writable env file path for refine-only settings."""
    candidates = (
        "/workspace/config/refiner.env",
        "/workspace/config/.env",
        "/run/refiner.env",
    )
    if prefer_existing:
        for candidate in candidates:
            try:
                if os.path.isfile(candidate) and os.path.getsize(candidate) > 0 and os.access(candidate, os.W_OK):
                    return candidate
            except OSError:
                continue
        for candidate in candidates:
            try:
                if os.path.isfile(candidate) and os.access(candidate, os.W_OK):
                    return candidate
            except OSError:
                continue
    for candidate in candidates:
        parent = os.path.dirname(candidate)
        try:
            if os.path.isdir(parent) and os.access(parent, os.W_OK):
                if os.path.isfile(candidate):
                    if os.access(candidate, os.W_OK):
                        return candidate
                    continue
                return candidate
        except OSError:
            continue
    return "/run/refiner.env"


def _parse_env_file(env_path: str) -> dict[str, str]:
    data: dict[str, str] = {}
    if not (os.path.exists(env_path) and os.path.getsize(env_path) > 0):
        return data
    with open(env_path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            if not key.startswith("REFINER_"):
                continue
            field = key[len("REFINER_"):].lower()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
                value = value[1:-1]
            value = value.replace('\\"', '"').replace("\\\\", "\\")
            data[field] = value
    return data


def _write_env_file(env_path: str, data: dict[str, object]) -> None:
    tmp_path = f"{env_path}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        for key, value in data.items():
            f.write(_format_env_line(f"REFINER_{key.upper()}", value))
    os.replace(tmp_path, env_path)


def _upsert_env_key(env_path: str, key: str, value: object) -> None:
    line = _format_env_line(key, value)
    lines: list[str] = []
    found = False
    if os.path.exists(env_path):
        with open(env_path, "r", encoding="utf-8") as f:
            for raw in f:
                if raw.startswith(f"{key}="):
                    lines.append(line)
                    found = True
                else:
                    lines.append(raw)
    if not found:
        if lines and not str(lines[-1]).endswith("\n"):
            lines[-1] = str(lines[-1]) + "\n"
        lines.append(line)
    tmp_path = f"{env_path}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.writelines(lines)
    os.replace(tmp_path, env_path)


@router.get("")
async def get_config():
    """获取当前配置（隐藏敏感信息）"""
    apply_host_env_aliases(force_shared=True)
    shared = shared_settings_from_emby_pulse()
    try:
        from overlay.transfer_settings_patch import sync_cloud115_runtime_settings

        sync_cloud115_runtime_settings()
    except Exception:
        pass

    emby_server_id = ""
    try:
        from overlay.refiner_engine.services.emby import EmbyClient

        ec = EmbyClient()
        try:
            info = await ec.get_system_info()
            if info:
                emby_server_id = info.get("Id", "")
        finally:
            await ec.close()
    except Exception:
        pass

    libraries: list[dict] = []
    excluded_set = {
        x.strip() for x in str(settings.exclude_library_ids or "").split(",") if x.strip()
    }
    try:
        from overlay.refiner_engine.services.emby import EmbyClient

        ec = EmbyClient()
        try:
            raw_libs = await ec.get_libraries()
            for lib in raw_libs or []:
                # keep movie libraries for quality-scan exclusions
                if lib.get("CollectionType") and lib.get("CollectionType") != "movies":
                    continue
                lib_id = str(lib.get("ItemId") or lib.get("Id") or "")
                if not lib_id:
                    continue
                libraries.append(
                    {
                        "id": lib_id,
                        "name": lib.get("Name") or "",
                        "excluded": lib_id in excluded_set,
                    }
                )
        finally:
            await ec.close()
    except Exception:
        libraries = []

    return {
        "status": "success",
        "data": {
            "emby_host": settings.emby_host,
            "emby_server_id": emby_server_id,
            "emby_api_key": ("••••" + settings.emby_api_key[-4:]) if settings.emby_api_key else "",
            "moviepilot_url": settings.moviepilot_url,
            "moviepilot_token": ("••••" + settings.moviepilot_token[-4:]) if settings.moviepilot_token else "",
            "hdhive_source": "system_plugin",
            "cloud115_cookie": "已设置" if settings.cloud115_cookie else "",
            "cloud115_folder_id": settings.cloud115_folder_id,
            "clouddrive_url": settings.clouddrive_url,
            "clouddrive_token": "已设置" if settings.clouddrive_token else "",
            "exclude_library_ids": settings.exclude_library_ids,
            "scan_schedule": settings.scan_schedule,
            "proxy": settings.proxy,
            "tg_bot_token": "已设置" if settings.tg_bot_token else "",
            "tg_chat_id": settings.tg_chat_id,
            "tg_notify_events": settings.tg_notify_events,
            "shared_from_ep": {key: bool(shared.get(key)) for key in SHARED_KEYS},
            "env_path": _resolve_env_path(prefer_existing=True),
            "libraries": libraries,
        },
    }


@router.post("")
async def save_config(config: ConfigModel):
    """保存洗版专属配置；Emby/MP/代理/TG 复用 EmbyPulse 系统设置。"""
    env_path = _resolve_env_path(prefer_existing=True)
    try:
        payload = config.model_dump()
        for key in SHARED_KEYS:
            payload.pop(key, None)

        exclusive = {key: payload.get(key, getattr(settings, key, "")) for key in EXCLUSIVE_KEYS}
        masked_values = {"已设置"}
        for key in SENSITIVE_EXCLUSIVE_KEYS:
            val = exclusive.get(key, "")
            existing = getattr(settings, key, "")
            if existing and (not val or val in masked_values or str(val).startswith("••••")):
                exclusive[key] = existing

        merged = _parse_env_file(env_path)
        for key in EXCLUSIVE_KEYS:
            if key not in merged:
                merged[key] = getattr(settings, key, "")
        merged.update(exclusive)

        apply_host_env_aliases(force_shared=True)
        for key, value in shared_settings_from_emby_pulse().items():
            merged[key] = value or getattr(settings, key, "")

        _write_env_file(env_path, merged)

        for key, value in exclusive.items():
            setattr(settings, key, value)
        apply_host_env_aliases(force_shared=True)
        return {
            "status": "success",
            "message": (
                f"洗版专属配置已保存到 {env_path}"
                "（115 由插件中心管理，CloudDrive2/影巢/Emby/MP/代理/TG 复用系统设置）"
            ),
            "env_path": env_path,
        }
    except Exception as exc:
        raise HTTPException(500, f"保存失败: {exc}") from exc


@router.post("/test/emby")
async def test_emby():
    """测试 Emby 连接"""
    from overlay.refiner_engine.services.emby import EmbyClient

    emby = EmbyClient()
    try:
        info = await emby.get_system_info()
        if info:
            return {"status": "success", "message": f"已连接到 Emby: {info.get('ServerName', '')}"}
        return {"status": "error", "message": "连接失败"}
    finally:
        await emby.close()


@router.post("/test/moviepilot")
async def test_moviepilot():
    """测试 MoviePilot 连接"""
    from overlay.refiner_engine.services.moviepilot import MoviePilotClient

    mp = MoviePilotClient()
    try:
        result = await mp.check_connectivity()
        return {
            "status": "success" if result.get("ok") else "error",
            "message": result.get("message", "连接失败"),
        }
    finally:
        await mp.close()


@router.post("/test/hdhive")
async def test_hdhive():
    """测试系统影巢资源中心连接。"""
    from overlay.refiner_engine.services.official_hdhive import OfficialHDHiveClient

    hd = OfficialHDHiveClient()
    try:
        result = await hd.check_connectivity()
        return {
            "status": "success" if result.get("ok") else "error",
            "message": result.get("message", "连接失败"),
        }
    finally:
        await hd.close()


@router.post("/test/cloud115")
async def test_cloud115():
    """测试 115 网盘连接"""
    from overlay.refiner_engine.services.cloud115 import Cloud115Client

    c115 = Cloud115Client()
    try:
        ok = await c115.check_connectivity()
        return {
            "status": "success" if ok else "error",
            "message": "连接成功" if ok else "连接失败",
        }
    finally:
        await c115.close()


@router.post("/test/clouddrive")
async def test_clouddrive():
    """测试 CloudDrive2 连接，并刷新目录缓存。"""
    from overlay.refiner_engine.services.clouddrive import CloudDriveClient

    cd2 = CloudDriveClient()
    try:
        result = await cd2.check_connectivity()
        return {
            "status": "success" if result.get("ok") else "error",
            "message": result.get("message", "连接失败"),
        }
    finally:
        await cd2.close()


@router.post("/test/telegram")
async def test_telegram():
    """测试 Telegram 机器人连接"""
    from overlay.refiner_engine.services.telegram import TelegramNotifier

    tg = TelegramNotifier()
    try:
        ok = await tg.check_connectivity()
        return {
            "status": "success" if ok else "error",
            "message": "机器人连接成功" if ok else "连接失败，请检查 Token",
        }
    finally:
        await tg.close()


@router.post("/test/telegram/send")
async def send_test_message():
    """发送测试通知"""
    from overlay.refiner_engine.services.telegram import TelegramNotifier

    tg = TelegramNotifier()
    try:
        ok = await tg.send_message("✅ *Media Refiner* 测试通知\n\n如果你收到这条消息，说明 TG 机器人配置正确喵～")
        return {
            "status": "success" if ok else "error",
            "message": "消息已发送" if ok else "发送失败，请检查 Token 和 Chat ID",
        }
    finally:
        await tg.close()


@router.post("/schedule")
async def set_scan_schedule(body: dict = Body(...)):
    """设置定时扫描间隔（小时），0=禁用"""
    hours = body.get("hours", "0")
    try:
        hours_int = int(hours)
        hours_int = max(0, min(168, hours_int))
    except (ValueError, TypeError) as exc:
        raise HTTPException(400, "无效的间隔值") from exc

    env_path = _resolve_env_path(prefer_existing=True)
    try:
        _upsert_env_key(env_path, "REFINER_SCAN_SCHEDULE", hours_int)
        settings.scan_schedule = str(hours_int)
        return {
            "status": "success",
            "data": {
                "scan_schedule": str(hours_int),
                "env_path": env_path,
            },
        }
    except Exception as exc:
        raise HTTPException(500, f"保存失败: {exc}") from exc
