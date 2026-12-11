"""影巢 HDHive API 服务 - 搜索 + 转存"""

from __future__ import annotations

import asyncio
import ipaddress
import os
import re
import unicodedata
from urllib.parse import urlparse

import httpx

from overlay import hdhive_cms_gateway as cms_gateway
from overlay.refiner_engine.config import settings


_ED2K_URL_RE = re.compile(
    r"ed2k://\|file\|[^|\r\n]+\|\d+\|[0-9a-f]{32}\|(?:[^|\r\n]*\|)*/",
    re.IGNORECASE,
)


def _normalized_tmdb_title(value) -> str:
    text = unicodedata.normalize("NFKC", str(value or ""))
    return re.sub(r"[\W_]+", "", text).casefold()


def _response_text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, dict):
        return " ".join(_response_text(item) for item in value.values())
    if isinstance(value, list):
        return " ".join(_response_text(item) for item in value)
    return str(value)


def _extract_ed2k_urls(value) -> list[str]:
    """递归提取 Symedia 响应中的 ED2K 文件链接，按出现顺序去重。"""
    urls: list[str] = []
    seen: set[str] = set()

    def collect(item) -> None:
        if isinstance(item, str):
            text = item.replace("\\/", "/")
            for match in _ED2K_URL_RE.finditer(text):
                url = match.group(0)
                key = url.lower()
                if key not in seen:
                    seen.add(key)
                    urls.append(url)
            return
        if isinstance(item, dict):
            for nested in item.values():
                collect(nested)
            return
        if isinstance(item, (list, tuple, set)):
            for nested in item:
                collect(nested)

    collect(value)
    return urls


def _is_offline_submitted_response(data, message: str = "") -> bool:
    """识别上游已经完成离线任务提交的响应，避免重复添加。"""
    if isinstance(data, dict):
        if str(data.get("transfer_mode") or "").strip().lower() == "ed2k_offline":
            return True
        offline = data.get("offline")
        if isinstance(offline, dict):
            state = offline.get("state")
            if state is True or state == 1 or str(state or "").strip().lower() in {"1", "true", "success"}:
                return True
    text = f"{message or ''} {_response_text(data)}".lower()
    return any(
        marker in text
        for marker in (
            "离线任务已提交",
            "离线任务添加成功",
            "离线下载已提交",
            "offline task submitted",
            "offline task added",
        )
    )


def _is_transfer_failure_response(data, message: str = "") -> bool:
    """某些 Symedia 响应仍会返回 HTTP 200/success=true，失败需以业务文案判定。"""
    text = f"{message or ''} {_response_text(data)}".lower()
    return any(
        marker in text
        for marker in (
            "没有成功转存的链接",
            "无成功转存",
            "未成功转存",
            "转存失败",
            "离线任务提交失败",
            "离线任务添加失败",
            "transfer failed",
            "failed to transfer",
            "offline task failed",
        )
    )


def _is_already_transferred_response(data, message: str = "") -> bool:
    text = f"{message or ''} {_response_text(data)}".lower()
    return any(
        marker in text
        for marker in (
            "你已经转存过该文件",
            "已经转存过",
            "已转存过",
            "已在 115",
            "已在115",
            "already transferred",
            "already exists",
            "already owned",
        )
    )


class HDHiveClient:
    """
    影巢资源中心 API 客户端

    模式:
    - openapi: https://re0.me/api/open + X-API-Key
    - symedia: 走 Symedia 搜索/转存
    - cms: 通过 CMS 登录会话调用统一代理，不接触任何影巢 OAuth token
    """

    BASE_URL = "https://re0.me/api/open"

    def __init__(self, api_key: str = "", proxy: str = ""):
        self.api_key = api_key or settings.hdhive_api_key
        self.mode = (settings.hdhive_mode or "openapi").strip().lower()
        if self.mode in {"cms", "authx", "cms-authx", "cms_proxy"}:
            self.mode = "cms"
        self.symedia_url = self._normalize_symedia_url(settings.symedia_url or "")
        self.symedia_cloud_type = settings.symedia_cloud_type or "channel_115"
        self.proxy = proxy or settings.proxy
        timeout = httpx.Timeout(240.0, connect=8.0, write=30.0, pool=30.0) if self.mode == "symedia" else 20.0
        client_kwargs = {"timeout": timeout, "verify": False}
        if self.proxy and not (self.mode == "symedia" and self._is_private_url(self.symedia_url)):
            client_kwargs["proxy"] = self.proxy
            print(f"[HDHive] 使用代理: {self.proxy}")
        elif self.proxy and self.mode == "symedia":
            print(f"[HDHive] Symedia 内网地址 {self.symedia_url}，已跳过全局代理")
        self._client = httpx.AsyncClient(**client_kwargs)

    @property
    def is_configured(self) -> bool:
        """检查是否已配置"""
        if self.mode == "symedia":
            return bool(self.symedia_url and (settings.symedia_token or settings.symedia_cookie))
        if self.mode == "cms":
            return cms_gateway.is_configured()
        return bool(self.api_key)

    def _headers(self) -> dict:
        return {
            "X-API-Key": self.api_key,
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        }

    def _symedia_headers(self) -> dict:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "Media-Refiner/1.1",
        }
        if settings.symedia_token:
            token = settings.symedia_token.strip()
            headers["Authorization"] = token if " " in token else f"Bearer {token}"
        if settings.symedia_cookie:
            headers["Cookie"] = settings.symedia_cookie.strip()
        return headers

    def _symedia_api_url(self, path: str) -> str:
        """Return a Symedia backend API URL, accepting either host root or /api/v1 base."""
        base = self.symedia_url
        if not base.endswith("/api/v1"):
            base = f"{base}/api/v1"
        return f"{base}{path if path.startswith('/') else '/' + path}"

    @staticmethod
    def _normalize_symedia_url(value: str) -> str:
        """兼容旧配置：Symedia host 网络实例当前 API 监听在 18095。"""
        text = (value or "").strip().rstrip("/")
        if not text:
            return ""
        return text

    @staticmethod
    def _is_private_url(value: str) -> bool:
        host = urlparse(value or "").hostname or ""
        if host in {"localhost", "127.0.0.1", "::1"}:
            return True
        try:
            ip = ipaddress.ip_address(host)
            return ip.is_private or ip.is_loopback or ip.is_link_local
        except ValueError:
            return host.endswith(".local")

    async def _symedia_search_request(self, payload: dict) -> httpx.Response:
        """搜索请求是只读操作，允许重试来兜住 Symedia/影巢偶发慢查询。"""
        last_error: Exception | None = None
        url = self._symedia_api_url("/discover/search_resources")
        for attempt in range(1, 4):
            try:
                return await self._client.post(
                    url,
                    json=payload,
                    headers=self._symedia_headers(),
                )
            except httpx.TransportError as e:
                last_error = e
                print(f"[HDHive] Symedia 搜索连接失败 {attempt}/3: {type(e).__name__}: {e}")
                if attempt < 3:
                    await asyncio.sleep(1.2 * attempt)
        detail = f"{type(last_error).__name__}: {last_error}" if last_error else "未知网络错误"
        raise RuntimeError(f"Symedia/影巢搜索超时，请稍后重试或检查 Symedia 影巢插件状态（{detail}）")

    async def _get(self, path: str, params: dict = None) -> dict | list | None:
        """GET 请求"""
        if self.mode == "cms":
            try:
                return await self._cms_post(path, dict(params or {}))
            except Exception as exc:
                print(f"[HDHive] CMS GET {path} failed: {type(exc).__name__}")
                return None
        if not self.is_configured:
            return None
        try:
            resp = await self._client.get(
                f"{self.BASE_URL}{path}",
                params=params,
                headers=self._headers(),
            )
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPStatusError as e:
            print(f"[HDHive] GET {path} HTTP {e.response.status_code}: {e.response.text[:200]}")
            return None
        except Exception as e:
            print(f"[HDHive] GET {path} failed: {e}")
            return None

    async def _post(self, path: str, data: dict = None) -> dict | None:
        """POST 请求"""
        if self.mode == "cms":
            try:
                return await self._cms_post(path, dict(data or {}))
            except Exception as exc:
                print(f"[HDHive] CMS POST {path} failed: {type(exc).__name__}")
                return None
        if not self.is_configured:
            return None
        try:
            resp = await self._client.post(
                f"{self.BASE_URL}{path}",
                json=data,
                headers=self._headers(),
            )
            resp.raise_for_status()
            return resp.json() if resp.content else {"status": "ok"}
        except httpx.HTTPStatusError as e:
            print(f"[HDHive] POST {path} HTTP {e.response.status_code}: {e.response.text[:200]}")
            return None
        except Exception as e:
            print(f"[HDHive] POST {path} failed: {e}")
            return None

    async def search(self, keyword: str = "", tmdb_id: int = 0,
                     emby_item_id: str = "", media_type: str = "movie", year: int | str = 0) -> list[dict]:
        """
        搜索影巢 115 资源

        优先级: tmdb_id > emby_item_id（自动解析 TMDB） > keyword
        返回资源列表，每个资源字段：
            title, share_size, unlock_points, is_unlocked,
            video_resolution[], source[], remark, slug,
            is_official, validate_status, user{username,nickname}
        """
        if self.mode == "symedia":
            return await self._symedia_search(keyword, tmdb_id, emby_item_id, media_type)
        if self.mode == "cms":
            return await self._cms_search(keyword, tmdb_id, emby_item_id, media_type, year=year)

        if not self.is_configured:
            raise RuntimeError("影巢未配置：请先在系统配置中设置 API Key")

        media_type = self._normalize_media_type(media_type)

        # 从 emby_id 获取 TMDB ID
        if not tmdb_id and emby_item_id:
            tmdb_id, resolved_type = await self._resolve_emby_info(emby_item_id)
            media_type = resolved_type or media_type

        if tmdb_id:
            resources = await self._get_resources(tmdb_id, media_type)
            print(f"[HDHive] 搜索 tmdb_id={tmdb_id} 返回 {len(resources)} 条结果")
            return resources

        # 没有 TMDB ID 时尝试 keyword（部分 endpoing 支持）
        if keyword:
            result = await self._post("/check/resource", {"keyword": keyword, "type": media_type})
            if isinstance(result, dict):
                items = result.get("data", result.get("results", []))
                print(f"[HDHive] 关键词搜索 {keyword!r} 返回 {len(items)} 条结果 (来源: POST /check/resource)")
                return items
            print(f"[HDHive] 关键词搜索 {keyword!r} 返回空 (result={result})")
            return result or []

        return []

    async def _resolve_tmdb_id(self, emby_item_id: str) -> int:
        """从 Emby 条目提取 TMDB ID"""
        tmdb_id, _ = await self._resolve_emby_info(emby_item_id)
        return tmdb_id

    async def _resolve_emby_info(self, emby_item_id: str) -> tuple[int, str]:
        """从 Emby 条目提取 TMDB ID，并推断 HDHive/Symedia 媒体类型。"""
        from overlay.refiner_engine.services.emby import EmbyClient
        emby = EmbyClient()
        try:
            item = await emby.get_item(
                emby_item_id,
                fields="ProviderIds,Type,SeriesId,SeriesName,ParentId",
            )
            if item:
                item_type = item.get("Type", "")
                media_type = self._normalize_media_type(item_type)
                if item_type in ("Episode", "Season") and item.get("SeriesId"):
                    series = await emby.get_item(item.get("SeriesId"), fields="ProviderIds,Type")
                    if series:
                        item = series
                        media_type = "tv"
                pid = item.get("ProviderIds", {})
                tmdb_str = pid.get("Tmdb", "")
                if tmdb_str and tmdb_str.isdigit():
                    return int(tmdb_str), media_type
        except Exception as e:
            print(f"[HDHive] 解析 TMDB ID 失败: {e}")
        finally:
            await emby.close()
        return 0, "movie"

    @staticmethod
    def _normalize_media_type(media_type: str = "movie") -> str:
        value = (media_type or "movie").strip().lower()
        if value in ("series", "season", "episode", "tvshow", "tv"):
            return "tv"
        return "movie"

    async def _get_resources(self, tmdb_id: int, media_type: str = "movie") -> list[dict]:
        """
        通过 TMDB ID 获取资源列表
        GET /api/open/resources/{type}/{tmdb_id}
        返回数组: [{title, slug, unlock_points, is_unlocked, ...}]
        """
        result = await self._get(f"/resources/{media_type}/{tmdb_id}")
        if isinstance(result, list):
            return result
        if isinstance(result, dict):
            data = result.get("data") or result.get("results") or []
            return data if isinstance(data, list) else []
        return []

    async def unlock(self, slug: str) -> dict | None:
        """解锁资源 - /resources/unlock"""
        if self.mode == "symedia":
            return await self._symedia_transfer(slug)
        if self.mode == "cms":
            return await self._cms_unlock(slug)
        slug = self._normalize_openapi_slug(slug)
        return await self._post("/resources/unlock", {"slug": slug})

    async def transfer(self, slug: str, folder_id: str = "") -> dict | None:
        """
        转存到 115 - /transfer
        folder_id: 目标文件夹 ID，空则用默认
        """
        if self.mode != "symedia":
            slug = self._normalize_openapi_slug(slug)
        data = {"slug": slug}
        if folder_id:
            data["folder_id"] = folder_id
        return await self._post("/transfer", data)

    async def unlock_and_transfer(self, slug: str, folder_id: str = "", force_transfer: bool = False) -> dict | None:
        """解锁并转存到 115
        1. 调用 HDHive unlock 获取 115 分享链接
        2. 如果资源尚未拥有，通过 115 API 转存到目标文件夹
        """
        if not str(folder_id or "").strip():
            from overlay.hdhive_transfer_folders import resolve_hdhive_category_folder

            folder_info = await resolve_hdhive_category_folder("")
            folder_id = str(folder_info.get("folder_id") or "").strip()
            if not folder_id:
                return {"status": "error", "message": "未解析到 115 转存目录", "data": None}
        if self.mode == "symedia":
            return await self._symedia_transfer(slug, folder_id, force_transfer=force_transfer)

        # CMS/OpenAPI 都只接受纯 slug；历史审核项可能把完整 URL 存在 slug 字段。
        slug = self._normalize_openapi_slug(slug)
        if not slug:
            return {"status": "error", "message": "缺少资源 slug", "data": None}
        unlock_result = await self.unlock(slug)
        if not unlock_result:
            return {"status": "error", "message": "HDHive unlock 返回空", "data": None}

        if unlock_result.get("success") is False:
            msg = str(unlock_result.get("message") or "HDHive 解锁失败").strip()
            return {"status": "error", "message": msg, "data": unlock_result}

        data = unlock_result.get("data") or {}
        if data.get("already_owned") and not force_transfer:
            return {"status": "already_owned", "message": "资源已在 115 中", "data": data}

        full_url = data.get("full_url") or data.get("url", "")
        if not full_url:
            if data.get("already_owned") and force_transfer:
                return {"status": "error", "message": "资源已在 115 中，但解锁结果没有分享链接，无法强制重新转存", "data": unlock_result}
            msg = str(unlock_result.get("message") or "").strip()
            detail = f"HDHive 解锁结果无分享链接"
            if msg:
                detail = f"{detail}: {msg}"
            return {"status": "error", "message": detail, "data": unlock_result}

        target_folder = folder_id
        ed2k_urls = _extract_ed2k_urls(full_url)
        if not ed2k_urls and str(full_url or "").strip().lower().startswith("magnet:?"):
            ed2k_urls = [str(full_url).strip()]
        if ed2k_urls:
            return await self._submit_ed2k_offline(
                ed2k_urls,
                target_folder,
                full_url,
                transfer_data=unlock_result,
            )

        from overlay.refiner_engine.services.cloud115 import Cloud115Client
        c115 = Cloud115Client()
        try:
            parsed = c115.extract_share_code(full_url)
            if not parsed:
                # 非 115 网盘链接（如夸克/百度等）。把解锁结果带回给调用方，
                # 夸克分享由 quark115 跨盘转存，不支持的网盘仍然失败。
                pan_type = "quark" if "pan.quark.cn" in str(full_url or "").lower() else "other"
                unlock_data = unlock_result.get("data")
                data = dict(unlock_data) if isinstance(unlock_data, dict) else {}
                data.setdefault("share_url", full_url)
                data.setdefault("pan_type", pan_type)
                return {
                    "status": "not_115",
                    "message": "非 115 网盘资源",
                    "pan_type": pan_type,
                    "data": data,
                }

            result = await c115.transfer_from_share(
                parsed["share_code"],
                parsed.get("receive_code", ""),
                target_folder
            )
            if result:
                if isinstance(result, dict):
                    result.setdefault("_share_code", parsed["share_code"])
                    result.setdefault("_receive_code", parsed.get("receive_code", ""))
                    result.setdefault("_target_folder", target_folder)
                state = result.get("state")
                if state is True:
                    return {"status": "transferred", "message": "115 转存已提交，等待落地校验", "data": result}
                err = result.get("error") or ""
                if "已经转存过" in err or "already" in err.lower():
                    return {"status": "already_owned", "message": "资源已在 115 中", "data": result}
                # 检测密码错误（提取码错误 / 密码错误等）
                err_lower = err.lower()
                is_password_error = any(kw in err_lower for kw in ["密码", "提取码", "password", "receive_code", "提取码错误", "密码错误"])
                print(f"[HDHive] 115 转存返回异常: {err}")
                if is_password_error:
                    return {"status": "password_error", "message": f"115 分享密码无效: {err[:60]}", "data": result}
                return {"status": "error", "message": f"115 转存失败: {err}", "data": result}
            return {"status": "error", "message": "115 API 无响应", "data": None}
        finally:
            await c115.close()

    async def get_account(self) -> dict | None:
        """获取账户信息"""
        return await self._get("/account")

    async def get_usage(self) -> dict | None:
        """获取用量统计"""
        return await self._get("/usage")

    async def get_usage_today(self) -> dict | None:
        """获取今日用量"""
        return await self._get("/usage/today")

    async def get_vip_weekly_quota(self) -> dict | None:
        """获取永V每周免费额度"""
        return await self._get("/vip/weekly-free-quota")

    async def checkin(self, is_gambler: bool = False) -> dict | None:
        """每日签到"""
        data = {"gambler": 1} if is_gambler else {}
        return await self._post("/checkin", data)

    async def check_connectivity(self) -> dict:
        """检查连接，返回详细状态"""
        if not self.is_configured:
            if self.mode == "symedia":
                return {"ok": False, "message": "未配置 Symedia：请设置 URL 和 Token/Cookie"}
            if self.mode == "cms":
                return {"ok": False, "message": "CMS 影巢统一代理未配置"}
            return {"ok": False, "message": "未配置影巢 API Key"}
        if self.mode == "cms":
            try:
                me = await self._cms_post("me", {})
                if isinstance(me, dict) and (me.get("success") is True or me.get("data")):
                    return {"ok": True, "message": "CMS 影巢连接成功（已复用 CMS 授权）"}
                return {"ok": False, "message": "CMS 影巢连接失败"}
            except Exception as e:
                return {"ok": False, "message": str(e)}
        if self.mode == "symedia":
            try:
                resp = await self._client.get(
                    self._symedia_api_url("/discover/hdhive_status"),
                    headers=self._symedia_headers(),
                )
                if resp.status_code in (401, 403):
                    return {"ok": False, "message": "Symedia 认证失败：请检查 Token/Cookie"}
                resp.raise_for_status()
                data = resp.json()
                if data.get("configured"):
                    return {"ok": True, "message": "Symedia 影巢连接成功"}
                return {"ok": False, "message": data.get("message") or "Symedia 影巢未授权"}
            except Exception as e:
                return {"ok": False, "message": f"Symedia 连接异常: {e}"}
        try:
            # 使用 /usage 替代已废弃的 /account
            usage = await self.get_usage()
            if usage is not None:
                return {"ok": True, "message": "连接成功"}
            # 降级: 用 /resources/movie/1 检查连通性
            result = await self._get("/resources/movie/1")
            if result is not None:
                return {"ok": True, "message": "连接成功（API 有限）"}
            return {"ok": False, "message": "连接失败：API 返回空"}
        except Exception as e:
            return {"ok": False, "message": f"连接异常: {e}"}

    async def close(self):
        await self._client.aclose()

    @staticmethod
    def _normalize_openapi_slug(value: str) -> str:
        """OpenAPI 只接受资源 slug；Symedia 搜索结果可能把完整 URL 放在 slug 字段。"""
        text = (value or "").strip()
        if not text:
            return ""
        if text.startswith("http://") or text.startswith("https://"):
            path = urlparse(text).path.rstrip("/")
            if path:
                return path.rsplit("/", 1)[-1]
        return text


    @staticmethod
    def _format_cms_auth_error(message: str = "", *, code: str = "", description: str = "", status: int = 0, action: str = "请求") -> str:
        """Convert CMS gateway failures to an actionable public message."""

        blob = " ".join(str(x) for x in (message, description, code) if x).lower()
        if "openapi_reauth_required" in blob or "重新授权" in blob or "revok" in blob:
            return "CMS 影巢授权已失效，请在 CMS 重新完成影巢授权"
        text_msg = (message or description or "").strip()
        if text_msg:
            prefix = f"CMS 影巢{action}失败"
            if code:
                return f"{prefix}: {text_msg}（{code}）"
            return f"{prefix}: {text_msg}"
        if status:
            return f"CMS 影巢{action}失败: HTTP {status}"
        return f"CMS 影巢{action}失败"

    async def _cms_post(self, path: str, payload: dict | None = None, *, allow_refresh: bool = True) -> dict:
        """Call one CMS-owned operation; no OAuth secret enters this process."""

        del allow_refresh
        if not self.is_configured:
            raise RuntimeError("CMS 影巢代理未配置")
        clean = "/" + str(path or "").strip().lstrip("/")
        clean = clean.rstrip("/") or "/"
        body = dict(payload or {})

        if clean == "/resources":
            operation = "resources"
            operation_payload = {
                "resource_type": body.get("resource_type"),
                "tmdb_id": body.get("tmdb_id"),
            }
        elif match := re.fullmatch(
            r"/resources/(movie|tv)/(\d{1,20})",
            clean,
        ):
            operation = "resources"
            operation_payload = {
                "resource_type": match.group(1),
                "tmdb_id": match.group(2),
            }
        elif clean in {"/resources/unlock", "/unlock"}:
            operation = "unlock"
            operation_payload = {
                "slug": body.get("slug"),
                "slugs": body.get("slugs"),
            }
        elif clean == "/checkin":
            operation = "checkin"
            operation_payload = {
                "is_gambler": bool(
                    body.get("gambler") or body.get("is_gambler")
                )
            }
        else:
            operation = "request"
            operation_payload = {
                "method": "GET",
                "path": clean,
                "body": body,
            }

        try:
            return await asyncio.to_thread(
                cms_gateway.proxy_call,
                operation,
                operation_payload,
            )
        except cms_gateway.HDHiveCMSGatewayError as exc:
            raise RuntimeError(
                self._format_cms_auth_error(
                    str(exc),
                    code=exc.code,
                    status=exc.status,
                    action="请求",
                )
            ) from exc

    @staticmethod
    def _normalize_cms_resource(item: dict, media_type: str = "movie") -> dict | None:
        if not isinstance(item, dict):
            return None
        raw_pan_type = str(item.get("pan_type") or item.get("drive_type") or "").strip().lower()
        pan_type = {
            "channel_115": "115",
            "115网盘": "115",
            "channel_quark": "quark",
            "quark": "quark",
            "夸克": "quark",
            "夸克网盘": "quark",
            "pan.quark.cn": "quark",
        }.get(raw_pan_type, raw_pan_type)
        raw_slug = str(
            item.get("slug")
            or item.get("hdhive_slug")
            or item.get("resource_url")
            or item.get("page_url")
            or item.get("url")
            or ""
        ).strip()
        slug = HDHiveClient._normalize_openapi_slug(raw_slug)
        resource_url = str(item.get("resource_url") or item.get("page_url") or item.get("url") or "").strip()
        if pan_type and pan_type not in {"115", "quark", "ed2k"} and not resource_url.lower().startswith("ed2k://") and not raw_slug.lower().startswith("ed2k://"):
            # Keep only cloud providers this workflow knows how to handle.
            return None
        normalized = dict(item)
        if pan_type in {"115", ""}:
            normalized["pan_type"] = "115"
            normalized["resource_kind"] = "115"
            normalized["is_ed2k"] = False
            if slug and not resource_url:
                resource_url = f"https://re0.me/resource/115/{slug}"
            if resource_url:
                normalized["resource_url"] = resource_url
                normalized["page_url"] = resource_url
        elif pan_type == "quark":
            normalized["pan_type"] = "quark"
            normalized["resource_kind"] = "quark"
            normalized["is_ed2k"] = False
            if slug and not resource_url:
                resource_url = f"https://re0.me/resource/quark/{slug}"
            if resource_url:
                normalized["resource_url"] = resource_url
                normalized["page_url"] = resource_url
        elif pan_type == "ed2k" or resource_url.lower().startswith("ed2k://") or raw_slug.lower().startswith("ed2k://"):
            normalized["pan_type"] = "ed2k"
            normalized["resource_kind"] = "ed2k"
            normalized["is_ed2k"] = True
        normalized.setdefault("source", ["HDHive"])
        normalized.setdefault("media_type", media_type)
        normalized["_source_label"] = "hdhive-cms"
        if slug:
            normalized["hdhive_slug"] = slug
            # Prefer pure slug for CMS unlock; keep URL mirrors for UI/agent ingest.
            normalized["slug"] = slug
        return normalized

    async def _cms_search(
        self,
        keyword: str = "",
        tmdb_id: int = 0,
        emby_item_id: str = "",
        media_type: str = "movie",
        year: int | str = 0,
    ) -> list[dict]:
        if not self.is_configured:
            raise RuntimeError("CMS 影巢统一代理未配置")
        if not tmdb_id and emby_item_id:
            tmdb_id, resolved_type = await self._resolve_emby_info(emby_item_id)
            media_type = resolved_type or media_type
        media_type = self._normalize_media_type(media_type)
        candidate_ids: list[int] = []
        target_year = int(year) if re.fullmatch(r"(?:18|19|20|21)\d{2}", str(year).strip()) else 0
        movie_year = target_year if media_type == "movie" else 0
        if not tmdb_id and keyword:
            # CMS/authx resources API is TMDB-based; resolve keyword via TMDB first.
            candidate_ids = await self._resolve_keyword_tmdb_candidates(
                keyword,
                media_type,
                year=target_year,
            )
        elif tmdb_id:
            candidate_ids = [int(tmdb_id)]
        if not candidate_ids:
            print(f"[HDHive] CMS 搜索缺少 tmdb_id keyword={keyword!r}")
            return []
        for candidate_id in candidate_ids:
            payload = await self._cms_post(
                "/resources",
                {"resource_type": media_type, "tmdb_id": str(candidate_id)},
            )
            raw_items = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(raw_items, list):
                raw_items = []
            results: list[dict] = []
            for item in raw_items:
                normalized = self._normalize_cms_resource(item, media_type)
                if normalized:
                    normalized["search_tmdb_id"] = candidate_id
                    if movie_year and not tmdb_id:
                        normalized.setdefault("year", movie_year)
                    results.append(normalized)
            print(
                f"[HDHive] CMS 搜索 tmdb_id={candidate_id} "
                f"返回 {len(results)} 条 115/夸克/ed2k 结果"
            )
            if results:
                return results
        return []

    async def _resolve_keyword_tmdb_candidates(
        self,
        keyword: str,
        media_type: str = "movie",
        year: int = 0,
    ) -> list[int]:
        api_key = str(getattr(settings, "tmdb_api_key", "") or "").strip()
        if not api_key:
            # fall back to EmbyPulse main config if available
            try:
                from app.core.config import cfg as pulse_cfg
                api_key = str(
                    getattr(pulse_cfg, "tmdb_api_key", "")
                    or pulse_cfg.get("tmdb_api_key", "")
                    or ""
                ).strip()
            except Exception:
                api_key = ""
        if not api_key:
            print("[HDHive] CMS 关键词搜索缺少 TMDB API Key")
            return []
        endpoint = "search/tv" if media_type == "tv" else "search/movie"
        try:
            params = {"api_key": api_key, "query": keyword, "language": "zh-CN", "page": 1}
            if media_type == "movie" and year:
                params["primary_release_year"] = year
            resp = await self._client.get(
                f"https://api.themoviedb.org/3/{endpoint}",
                params=params,
            )
            resp.raise_for_status()
            data = resp.json()
            rows = data.get("results") if isinstance(data, dict) else None
            if not isinstance(rows, list):
                return []
            candidates: list[int] = []
            seen: set[int] = set()
            query_title = _normalized_tmdb_title(keyword)
            if not query_title:
                return []
            for row in rows[:20]:
                if not isinstance(row, dict):
                    continue
                if media_type == "movie":
                    titles = {
                        _normalized_tmdb_title(row.get(key))
                        for key in ("title", "original_title")
                    }
                    row_year = str(row.get("release_date") or "")[:4]
                else:
                    titles = {
                        _normalized_tmdb_title(row.get(key))
                        for key in ("name", "original_name")
                    }
                    row_year = str(row.get("first_air_date") or "")[:4]
                if query_title not in titles:
                    continue
                if year and row_year != str(year):
                    continue
                try:
                    candidate_id = int(row.get("id") or 0)
                except (TypeError, ValueError):
                    candidate_id = 0
                if candidate_id > 0 and candidate_id not in seen:
                    seen.add(candidate_id)
                    candidates.append(candidate_id)
            return candidates
        except Exception as e:
            print(f"[HDHive] CMS 关键词解析 TMDB 失败: {e}")
            return []

    async def _resolve_keyword_tmdb_id(self, keyword: str, media_type: str = "movie") -> int:
        candidates = await self._resolve_keyword_tmdb_candidates(keyword, media_type)
        return candidates[0] if candidates else 0

    async def _cms_unlock(self, slug: str) -> dict | None:
        slug = self._normalize_openapi_slug(slug)
        if not slug:
            return {"success": False, "message": "缺少资源 slug", "data": None}
        try:
            payload = await self._cms_post("/resources/unlock", {"slug": slug})
        except Exception as e:
            return {"success": False, "message": str(e), "data": None}
        # Normalize to the openapi-like shape expected by unlock_and_transfer().
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            data = {}
        if not data.get("full_url"):
            url = str(data.get("url") or "").strip()
            code = str(data.get("access_code") or "").strip()
            if url and code and "password=" not in url:
                sep = "&" if "?" in url else "?"
                data["full_url"] = f"{url}{sep}password={code}"
            elif url:
                data["full_url"] = url
        return {
            "success": True if payload.get("success", True) else False,
            "message": payload.get("message") or "",
            "data": data,
        }

    async def _symedia_search(

        self,
        keyword: str = "",
        tmdb_id: int = 0,
        emby_item_id: str = "",
        media_type: str = "movie",
    ) -> list[dict]:
        if not self.is_configured:
            raise RuntimeError("影巢未配置：请先配置 Symedia URL 和 Token/Cookie")
        if not tmdb_id and emby_item_id:
            tmdb_id, resolved_type = await self._resolve_emby_info(emby_item_id)
            media_type = resolved_type or media_type
        media_type = self._normalize_media_type(media_type)

        base_payload = {
            "title": keyword or "",
            "media_type": media_type,
            "tmdb_id": tmdb_id or None,
            "target": "hdhive",
        }
        cloud_types = ("channel_115", "ed2k")
        responses = await asyncio.gather(
            *(
                self._symedia_search_request({**base_payload, "cloud_type": cloud_type})
                for cloud_type in cloud_types
            ),
            return_exceptions=True,
        )

        results: list[dict] = []
        seen_resources: set[str] = set()
        errors: list[str] = []
        for cloud_type, response in zip(cloud_types, responses):
            if isinstance(response, BaseException):
                errors.append(f"{cloud_type}: {response}")
                continue
            if response.status_code in (401, 403):
                raise RuntimeError("Symedia 认证失败：请检查 Token/Cookie")
            try:
                response.raise_for_status()
                data = response.json()
            except Exception as e:
                errors.append(f"{cloud_type}: {type(e).__name__}: {e}")
                continue
            hdhive = data.get("hdhive") if isinstance(data, dict) else {}
            if hdhive and hdhive.get("configured") is False:
                errors.append(f"{cloud_type}: {hdhive.get('message') or 'Symedia 影巢未授权'}")
                continue
            items = hdhive.get("items", []) if isinstance(hdhive, dict) else []
            for index, item in enumerate(items if isinstance(items, list) else []):
                if not isinstance(item, dict):
                    continue
                normalized = dict(item)
                resource_url = str(normalized.get("resource_url") or normalized.get("url") or "").strip()
                original_slug = str(normalized.get("slug") or "").strip()
                resource_hint = (resource_url or original_slug).lower()
                inferred_pan_type = ""
                if resource_hint.startswith("ed2k://") or "/resource/ed2k/" in resource_hint:
                    inferred_pan_type = "ed2k"
                elif "/resource/115/" in resource_hint:
                    inferred_pan_type = "115"
                raw_pan_type = str(
                    normalized.get("pan_type")
                    or inferred_pan_type
                    or ("ed2k" if cloud_type == "ed2k" else "115")
                ).strip().lower()
                if raw_pan_type in {"115", "channel_115"}:
                    pan_type = "115"
                elif raw_pan_type == "ed2k":
                    pan_type = "ed2k"
                else:
                    continue
                resource_key = (resource_url or original_slug).rstrip("/").casefold()
                if not resource_key:
                    resource_key = f"{cloud_type}:{index}:{normalized.get('title') or ''}".casefold()
                if resource_key in seen_resources:
                    continue
                seen_resources.add(resource_key)
                if resource_url:
                    normalized["hdhive_slug"] = original_slug
                    normalized["slug"] = resource_url
                    normalized.setdefault("page_url", resource_url)
                normalized["pan_type"] = pan_type
                normalized["resource_kind"] = pan_type
                normalized["is_ed2k"] = pan_type == "ed2k"
                normalized.setdefault("source", ["HDHive"])
                results.append(normalized)
        if errors:
            detail = "; ".join(errors)
            if not results:
                raise RuntimeError(f"Symedia 影巢搜索失败: {detail}")
            print(f"[HDHive] Symedia 影巢搜索部分失败，已保留 {len(results)} 条有效结果: {detail}")
        print(f"[HDHive] Symedia 搜索 tmdb_id={tmdb_id} 返回 {len(results)} 条结果")
        return results

    async def _submit_ed2k_offline(
        self,
        ed2k_urls: list[str],
        parent_id: str,
        resource_url: str,
        transfer_data=None,
    ) -> dict:
        """将解锁得到的 ED2K 链接直接提交到 115 目标目录。"""
        from overlay.refiner_engine.services.cloud115 import Cloud115Client

        unique_urls = list(dict.fromkeys(url for url in ed2k_urls if url))
        data = dict(transfer_data) if isinstance(transfer_data, dict) else {}
        if transfer_data is not None and not isinstance(transfer_data, dict):
            data["symedia_response"] = transfer_data
        data.update({
            "transfer_mode": "ed2k_offline",
            "ed2k_url": unique_urls[0] if unique_urls else "",
            "ed2k_urls": unique_urls,
            "_target_folder": str(parent_id or "0"),
            "_resource_url": resource_url,
        })
        if not unique_urls:
            return {"status": "error", "message": "影巢解锁结果无有效 ED2K 链接", "data": data}

        client = Cloud115Client()
        submissions: list[dict] = []
        try:
            for ed2k_url in unique_urls:
                try:
                    result = await client.create_offline_task(ed2k_url, str(parent_id or "0"))
                except Exception as e:
                    result = {
                        "state": False,
                        "success": False,
                        "error": f"115 离线接口异常: {e}",
                    }
                submissions.append({"url": ed2k_url, "response": result})
        finally:
            await client.close()

        def submitted(item: dict) -> bool:
            result = item.get("response")
            if not isinstance(result, dict):
                return False
            state = result.get("state")
            return state is True or state == 1 or str(state or "").strip().lower() in {"1", "true", "success"}

        accepted = [item for item in submissions if submitted(item)]
        data["offline"] = submissions[0]["response"] if len(submissions) == 1 else submissions
        data["offline_results"] = submissions
        if not accepted:
            first = submissions[0].get("response") if submissions else None
            error = ""
            if isinstance(first, dict):
                error = str(
                    first.get("error_msg")
                    or first.get("error")
                    or first.get("message")
                    or first.get("msg")
                    or ""
                ).strip()
            return {
                "status": "error",
                "message": f"ED2K 提交 115 离线失败: {error or '115 API 未确认任务'}",
                "data": data,
            }
        if len(accepted) < len(submissions):
            return {
                "status": "transferred",
                "message": f"ED2K 已部分提交到 115 离线目录（{len(accepted)}/{len(submissions)}）",
                "data": data,
            }
        return {
            "status": "transferred",
            "message": "ED2K 已提交到 115 离线目录",
            "data": data,
        }

    async def _symedia_transfer(self, resource_url: str, folder_id: str = "", force_transfer: bool = False) -> dict | None:
        if not self.is_configured:
            return {"status": "error", "message": "未配置 Symedia：请设置 URL 和 Token/Cookie", "data": None}
        if not resource_url:
            return {"status": "error", "message": "Symedia 转存缺少资源链接", "data": None}

        if not str(folder_id or "").strip():
            from overlay.hdhive_transfer_folders import resolve_hdhive_category_folder

            folder_info = await resolve_hdhive_category_folder("")
            folder_id = str(folder_info.get("folder_id") or "").strip()
        parent_id = folder_id
        if not parent_id:
            return {"status": "error", "message": "未解析到 115 转存目录", "data": None}
        direct_ed2k_urls = _extract_ed2k_urls(resource_url)
        if direct_ed2k_urls:
            return await self._submit_ed2k_offline(
                direct_ed2k_urls,
                parent_id,
                resource_url,
            )
        resource_lower = resource_url.lower()
        transfer_cloud_type = "ed2k" if "/resource/ed2k/" in resource_lower else self.symedia_cloud_type
        payload = {
            "cloud_type": transfer_cloud_type,
            "parent_id": parent_id,
            "url": resource_url,
        }
        if force_transfer:
            payload["force"] = True
            payload["force_transfer"] = True
        resp = await self._client.post(
            self._symedia_api_url("/telegramsearch/transfer"),
            json=payload,
            headers=self._symedia_headers(),
        )
        if resp.status_code in (401, 403):
            return {"status": "error", "message": "Symedia 认证失败：请检查 Token/Cookie", "data": None}
        try:
            data = resp.json()
        except Exception:
            data = {"text": resp.text[:500]}
        if isinstance(data, dict):
            data.setdefault("_target_folder", parent_id)
            data.setdefault("_resource_url", resource_url)
        message = ""
        if isinstance(data, dict):
            message = str(data.get("message") or data.get("msg") or data.get("error") or "")
        if _is_already_transferred_response(data, message):
            return {"status": "already_owned", "message": "资源已在 115 中（已转存过该文件）", "data": data}
        if resp.is_error:
            return {"status": "error", "message": f"Symedia 转存失败: HTTP {resp.status_code}", "data": data}
        if (isinstance(data, dict) and data.get("success") is False) or _is_transfer_failure_response(data, message):
            return {"status": "error", "message": message or "Symedia 转存失败", "data": data}
        ed2k_urls = _extract_ed2k_urls(data)
        if ed2k_urls:
            if _is_offline_submitted_response(data, message):
                if isinstance(data, dict):
                    data.setdefault("transfer_mode", "ed2k_offline")
                    data.setdefault("ed2k_url", ed2k_urls[0])
                    data.setdefault("ed2k_urls", ed2k_urls)
                return {
                    "status": "transferred",
                    "message": message or "ED2K 已提交到 115 离线目录",
                    "data": data,
                }
            return await self._submit_ed2k_offline(
                ed2k_urls,
                parent_id,
                resource_url,
                transfer_data=data,
            )
        if isinstance(data, dict) and data.get("success") is True:
            return {"status": "transferred", "message": message or "Symedia 转存已提交，等待落地校验", "data": data}
        return {"status": "submitted", "message": message or "已提交 Symedia 转存，等待落地确认", "data": data}
