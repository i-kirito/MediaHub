"""Adapter for the EmbyPulse 1.3.74 official HDHive plugin."""

from __future__ import annotations

import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Any
from urllib.parse import urlparse


OFFICIAL_BINDING_MESSAGE = (
    "未绑定官方影巢账号，请先到「插件中心 → 影巢资源中心」"
    "完成授权并设置主账号"
)
OFFICIAL_PRIMARY_ACCOUNT_MESSAGE = (
    "未设置官方影巢主账号，请先到「插件中心 → 影巢资源中心」"
    "选择一个已授权账号作为主账号"
)
OFFICIAL_AUTHORIZATION_MESSAGE = (
    "官方影巢主账号授权已失效，请到「插件中心 → 影巢资源中心」重新授权"
)
OFFICIAL_PLUGIN_DISABLED_MESSAGE = "官方影巢资源中心插件未启用"
OFFICIAL_PRO_REQUIRED_MESSAGE = "官方影巢资源中心需要有效的 MediaHub Pro 授权"
OFFICIAL_PENDING_STATUSES = {"queued", "waiting", "running"}
OFFICIAL_TERMINAL_STATUSES = {"success", "failed"}
_TRUE_VALUES = {"1", "true", "yes", "on"}
_FALSE_VALUES = {"", "0", "false", "no", "off"}


def official_hdhive_enabled() -> bool:
    raw = str(os.getenv("EP_HDHIVE_USE_VENDOR") or "").strip()
    normalized = raw.lower()
    if normalized in _TRUE_VALUES:
        return True
    if normalized in _FALSE_VALUES:
        return False
    raise RuntimeError(
        "EP_HDHIVE_USE_VENDOR 配置无效，必须使用 1/0、true/false、yes/no 或 on/off"
    )


def official_job_id(response: dict | None) -> int:
    if not isinstance(response, dict):
        return 0
    data = response.get("data")
    if not isinstance(data, dict):
        data = {}
    value = data.get("job_id") or response.get("job_id")
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError):
        return 0


def official_job_status(response: dict | None) -> str:
    if not isinstance(response, dict):
        return ""
    status = str(response.get("status") or "").strip().lower()
    if status:
        return status
    data = response.get("data")
    if isinstance(data, dict):
        return str(data.get("job_status") or data.get("status") or "").strip().lower()
    return ""


def _normalize_slug(value: str) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    if text.startswith(("http://", "https://")):
        path = urlparse(text).path.rstrip("/")
        if path:
            return path.rsplit("/", 1)[-1]
    return text


def _official_plugin() -> Any:
    from app.plugins import get_plugin

    plugin = get_plugin("hdhive")
    if plugin is None:
        raise RuntimeError("官方影巢资源中心插件不可用")
    return plugin


def _plugin_store(plugin: Any | None = None) -> Any:
    plugin = plugin or _official_plugin()
    store = getattr(plugin, "store", None)
    if store is None:
        raise RuntimeError("官方影巢资源中心存储接口不可用")
    return store


def _plugin_and_account() -> tuple[Any, dict]:
    plugin = _official_plugin()
    if getattr(plugin, "enabled", None) is False:
        raise RuntimeError(OFFICIAL_PLUGIN_DISABLED_MESSAGE)

    is_available = getattr(plugin, "is_available", None)
    if not callable(is_available):
        raise RuntimeError("官方影巢资源中心状态接口不可用")
    try:
        available = bool(is_available())
    except Exception as exc:
        raise RuntimeError(str(exc) or "官方影巢资源中心状态检查失败") from exc
    if not available:
        raise RuntimeError(OFFICIAL_PRO_REQUIRED_MESSAGE)

    store = _plugin_store(plugin)
    get_account = getattr(store, "get_account", None)
    if not callable(get_account):
        raise RuntimeError("官方影巢资源中心存储接口不可用")
    try:
        account = get_account(account_id=None, public=False)
    except Exception as exc:
        raise RuntimeError(str(exc) or "官方影巢主账号读取失败") from exc
    if not isinstance(account, dict) or not account:
        raise RuntimeError(OFFICIAL_BINDING_MESSAGE)
    if "is_primary" in account and not bool(account.get("is_primary")):
        raise RuntimeError(OFFICIAL_PRIMARY_ACCOUNT_MESSAGE)

    account_id = account.get("id")
    is_authorized = getattr(plugin, "_is_authorized", None)
    if callable(is_authorized):
        try:
            authorized = bool(is_authorized(account_id))
        except Exception as exc:
            raise RuntimeError(str(exc) or "官方影巢主账号授权检查失败") from exc
        if not authorized:
            raise RuntimeError(OFFICIAL_AUTHORIZATION_MESSAGE)
    return plugin, account


def _normalize_resource(item: dict, media_type: str) -> dict:
    normalized = dict(item or {})
    slug = _normalize_slug(
        normalized.get("slug")
        or normalized.get("hdhive_slug")
        or normalized.get("resource_url")
        or normalized.get("page_url")
        or ""
    )
    if slug:
        normalized["slug"] = slug
        normalized["hdhive_slug"] = slug
        detail_url = f"https://re0.me/resource/115/{slug}"
        normalized.setdefault("resource_url", detail_url)
        normalized.setdefault("page_url", detail_url)
    normalized["pan_type"] = "115"
    normalized["resource_kind"] = "115"
    normalized["media_type"] = media_type
    normalized.setdefault("source", ["HDHive"])
    normalized["_source_label"] = "hdhive-official"
    return normalized


def _public_job(job: dict | None) -> dict:
    if not isinstance(job, dict):
        return {}
    result = job.get("result_data")
    if not isinstance(result, dict):
        result = {}
    return {
        "id": job.get("id"),
        "status": str(job.get("status") or "").strip().lower(),
        "title": str(job.get("title") or ""),
        "points_cost": job.get("points_cost"),
        "error_message": str(job.get("error_message") or ""),
        "result_data": result,
    }


async def get_official_unlock_job(job_id: int) -> dict:
    plugin = _official_plugin()
    store = _plugin_store(plugin)
    get_job = getattr(store, "get_unlock_job", None)
    if not callable(get_job):
        raise RuntimeError("官方影巢任务查询接口不可用")
    job = await asyncio.to_thread(get_job, int(job_id))
    return _public_job(job)


def normalize_official_job_result(job: dict) -> dict:
    status = str(job.get("status") or "").strip().lower()
    result = job.get("result_data")
    if not isinstance(result, dict):
        result = {}
    if status == "success":
        message = (
            str(result.get("message") or "").strip()
            or "官方影巢已完成解锁并转存"
        )
        return {
            "status": "transferred",
            "message": message,
            "data": result,
            "official_job_id": job.get("id"),
            "official_job_status": status,
        }
    if status == "failed":
        message = (
            str(job.get("error_message") or "").strip()
            or str(result.get("message") or "").strip()
            or "官方影巢任务执行失败"
        )
        return {
            "status": "error",
            "message": message,
            "data": result,
            "official_job_id": job.get("id"),
            "official_job_status": status,
        }
    return {
        "status": status or "queued",
        "message": "官方影巢任务正在队列中处理",
        "data": result,
        "official_job_id": job.get("id"),
        "official_job_status": status or "queued",
    }


class OfficialHDHiveClient:
    """Expose the subset of ``HDHiveClient`` used by refiner workflows."""

    mode = "official"

    def __init__(self, *_args, **_kwargs):
        self._closed = False
        self._thread_name_prefix = f"ep-hdhive-official-{id(self):x}"
        self._executor = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix=self._thread_name_prefix,
        )

    @property
    def is_configured(self) -> bool:
        try:
            _plugin_and_account()
            return True
        except RuntimeError:
            return False

    async def _run_sync(self, func, /, *args, **kwargs):
        if self._closed:
            raise RuntimeError("官方影巢客户端已关闭")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._executor,
            partial(func, *args, **kwargs),
        )

    @staticmethod
    def _normalize_media_type(media_type: str = "movie") -> str:
        value = str(media_type or "movie").strip().lower()
        if value in {"series", "season", "episode", "tvshow", "tv"}:
            return "tv"
        return "movie"

    async def _resolve_emby_info(self, emby_item_id: str) -> tuple[int, str]:
        from overlay.refiner_engine.services.emby import EmbyClient

        emby = EmbyClient()
        try:
            item = await emby.get_item(
                emby_item_id,
                fields="ProviderIds,Type,SeriesId,SeriesName,ParentId",
            )
            if not isinstance(item, dict):
                return 0, "movie"
            item_type = str(item.get("Type") or "")
            media_type = self._normalize_media_type(item_type)
            if item_type in {"Episode", "Season"} and item.get("SeriesId"):
                series = await emby.get_item(
                    str(item.get("SeriesId")),
                    fields="ProviderIds,Type",
                )
                if isinstance(series, dict):
                    item = series
                    media_type = "tv"
            provider_ids = item.get("ProviderIds")
            if not isinstance(provider_ids, dict):
                return 0, media_type
            tmdb_text = str(
                provider_ids.get("Tmdb")
                or provider_ids.get("TmdbId")
                or ""
            ).strip()
            return (
                int(tmdb_text) if tmdb_text.isdigit() else 0,
                media_type,
            )
        finally:
            await emby.close()

    async def _resolve_keyword_tmdb_id(
        self,
        keyword: str,
        media_type: str = "movie",
    ) -> int:
        import httpx

        from overlay.refiner_engine.config import settings

        api_key = str(getattr(settings, "tmdb_api_key", "") or "").strip()
        if not api_key:
            try:
                from app.core.config import cfg as pulse_cfg

                getter = getattr(pulse_cfg, "get", None)
                value = (
                    getter("tmdb_api_key", "")
                    if callable(getter)
                    else getattr(pulse_cfg, "tmdb_api_key", "")
                )
                api_key = str(value or "").strip()
            except Exception:
                api_key = ""
        if not api_key:
            return 0

        client_options: dict[str, Any] = {
            "timeout": 20.0,
            "verify": True,
        }
        proxy = str(getattr(settings, "proxy", "") or "").strip()
        if proxy:
            client_options["proxy"] = proxy
        endpoint = "search/tv" if media_type == "tv" else "search/movie"
        try:
            async with httpx.AsyncClient(**client_options) as client:
                response = await client.get(
                    f"https://api.themoviedb.org/3/{endpoint}",
                    params={
                        "api_key": api_key,
                        "query": keyword,
                        "language": "zh-CN",
                        "page": 1,
                    },
                )
                response.raise_for_status()
                payload = response.json()
        except Exception:
            return 0
        results = payload.get("results") if isinstance(payload, dict) else None
        if not isinstance(results, list) or not results:
            return 0
        first = results[0] if isinstance(results[0], dict) else {}
        try:
            return max(0, int(first.get("id") or 0))
        except (TypeError, ValueError):
            return 0

    async def search(
        self,
        keyword: str = "",
        tmdb_id: int = 0,
        emby_item_id: str = "",
        media_type: str = "movie",
    ) -> list[dict]:
        plugin, _ = await self._run_sync(_plugin_and_account)
        media_type = self._normalize_media_type(media_type)
        if not tmdb_id and emby_item_id:
            tmdb_id, resolved_type = await self._resolve_emby_info(emby_item_id)
            media_type = resolved_type or media_type
        if not tmdb_id and keyword:
            tmdb_id = await self._resolve_keyword_tmdb_id(keyword, media_type)
        if not tmdb_id:
            raise RuntimeError("官方影巢搜索需要有效的 TMDB ID")

        search = getattr(plugin, "_search_by_tmdb", None)
        if not callable(search):
            raise RuntimeError("官方影巢搜索接口不可用")
        response = await self._run_sync(
            search,
            int(tmdb_id),
            media_type,
            1,
            100,
        )
        if not isinstance(response, dict) or response.get("status") != "success":
            message = (
                str(response.get("message") or "").strip()
                if isinstance(response, dict)
                else ""
            )
            raise RuntimeError(message or "官方影巢搜索失败")
        items = response.get("data")
        if not isinstance(items, list):
            return []
        return [
            _normalize_resource(item, media_type)
            for item in items
            if isinstance(item, dict)
        ]

    async def unlock_and_transfer(
        self,
        slug: str,
        folder_id: str = "",
        force_transfer: bool = False,
        *,
        resource_quote: dict | None = None,
    ) -> dict:
        del force_transfer
        normalized_slug = _normalize_slug(slug)
        if not normalized_slug:
            return {"status": "error", "message": "缺少影巢资源标识"}
        plugin, _ = await self._run_sync(_plugin_and_account)
        enqueue = getattr(plugin, "enqueue_unlock", None)
        if not callable(enqueue):
            return {"status": "error", "message": "官方影巢解锁队列不可用"}

        quote = resource_quote if isinstance(resource_quote, dict) else None
        if quote is None:
            get_quote = getattr(plugin, "_get_resource_quote", None)
        else:
            get_quote = None
        if callable(get_quote):
            try:
                quote = await self._run_sync(get_quote, normalized_slug)
            except Exception:
                quote = None
        response = await self._run_sync(
            enqueue,
            normalized_slug,
            folder_id=str(folder_id or ""),
            origin="refiner_official",
            request_data={"source": "refiner_official"},
            account_id=None,
            resource_quote=quote,
        )
        if not isinstance(response, dict):
            return {"status": "error", "message": "官方影巢队列返回无效"}
        return response

    async def check_connectivity(self) -> dict:
        try:
            await self._run_sync(_plugin_and_account)
        except RuntimeError as exc:
            return {"ok": False, "message": str(exc)}
        return {"ok": True, "message": "官方影巢资源中心连接正常"}

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._executor.shutdown(wait=True, cancel_futures=True)


class RefinerHDHiveClient:
    """Select the official adapter only for explicitly opted-in images."""

    def __new__(cls, *args, **kwargs):
        if official_hdhive_enabled():
            return OfficialHDHiveClient(*args, **kwargs)
        from overlay.refiner_engine.services.hdhive import (
            HDHiveClient as LegacyHDHiveClient,
        )

        return LegacyHDHiveClient(*args, **kwargs)


__all__ = [
    "OFFICIAL_AUTHORIZATION_MESSAGE",
    "OFFICIAL_BINDING_MESSAGE",
    "OFFICIAL_PENDING_STATUSES",
    "OFFICIAL_PLUGIN_DISABLED_MESSAGE",
    "OFFICIAL_PRIMARY_ACCOUNT_MESSAGE",
    "OFFICIAL_PRO_REQUIRED_MESSAGE",
    "OFFICIAL_TERMINAL_STATUSES",
    "OfficialHDHiveClient",
    "RefinerHDHiveClient",
    "get_official_unlock_job",
    "normalize_official_job_result",
    "official_hdhive_enabled",
    "official_job_id",
    "official_job_status",
]
