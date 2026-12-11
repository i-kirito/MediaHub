"""
影巢到 FCloudPan 资源转发插件
Re0.me (YingChao) to FCloudPan Resource Forwarder

流程：
1. 用户在 re0.me 浏览资源
2. 调用插件 API 解析资源信息（网盘链接、提取码、资源属性）
3. 插件调用 FCloudPan API 发布资源

作者：基于 autofill-studio 移植
日期：2026-09-12
"""
from __future__ import annotations

import re
import asyncio
import hashlib
import sqlite3
import json
import logging
import httpx
from typing import Any
from urllib.parse import urlparse, parse_qs, urljoin

from fastapi import Request, APIRouter, HTTPException, Depends
from fastapi.responses import JSONResponse

from app.plugins.base import PluginBase
from app.core.deps import require_admin
from app.core.config import SYSTEM_DB_PATH
from .telegram_forward_source import DEFAULT_CHANNEL_TEXT

logger = logging.getLogger(__name__)


# ============================================================================
# 网盘域名映射表（与原插件相同，用于识别 re0.me 上的资源链接）
# ============================================================================

DISK_SOURCE_MAP = [
    ["115.com", "115", ["115", "115网盘"]],
    ["115cdn.com", "115", ["115", "115网盘"]],
    ["anxia.com", "115", ["115", "115网盘"]],
    ["123pan.com", "123", ["123", "123云盘"]],
    ["123684.com", "123", ["123", "123云盘"]],
    ["123865.com", "123", ["123", "123云盘"]],
    ["123912.com", "123", ["123", "123云盘"]],
    ["123952.com", "123", ["123", "123云盘"]],
    ["pan.quark.cn", "夸克", ["夸克", "夸克网盘", "Quark"]],
    ["alipan.com", "阿里", ["阿里", "阿里云盘", "Aliyun"]],
    ["aliyundrive.com", "阿里", ["阿里", "阿里云盘"]],
    ["pan.baidu.com", "百度", ["百度", "百度网盘", "Baidu"]],
    ["pan.xunlei.com", "迅雷", ["迅雷", "迅雷网盘", "Xunlei"]],
    ["drive.uc.cn", "UC", ["UC", "UC网盘"]],
    ["cloud.189.cn", "天翼", ["天翼", "天翼云盘"]],
    ["caiyun.139.com", "移动", ["移动", "移动云盘"]],
    ["yun.139.com", "移动", ["移动", "移动云盘"]],
    ["guangyapan.com", "光鸭", ["光鸭", "光鸭网盘"]],
    ["mypikpak.com", "PikPak", ["PikPak"]],
]

DISK_123_PATTERN = re.compile(r"^123\d{3}\.com$", re.IGNORECASE)


def disk_info_of(url: str) -> dict[str, Any] | None:
    """识别网盘类型"""
    if not url:
        return None
    try:
        parsed = urlparse(url)
        hostname = parsed.hostname or ""
        if not hostname:
            return None
        hostname_lower = hostname.lower()
        for disk_host, disk_source, disk_aliases in DISK_SOURCE_MAP:
            if hostname_lower == disk_host.lower() or hostname_lower.endswith("." + disk_host.lower()):
                return {"source": disk_source, "aliases": disk_aliases, "hostname": hostname}
        if DISK_123_PATTERN.match(hostname_lower):
            return {"source": "123", "aliases": ["123", "123云盘"], "hostname": hostname}
        return None
    except Exception as e:
        logger.warning(f"disk_info_of parse error: {e}")
        return None


def clean_share_url(url: str) -> str:
    """清理分享链接"""
    if not url:
        return ""
    url = re.sub(r"#.*$", "", url)
    url = re.sub(r"/$", "", url)
    return url


def extract_pwd(url: str, context_text: str = "") -> str:
    """提取分享提取码"""
    try:
        parsed = urlparse(url)
        params = parse_qs(parsed.query)
        for key in ["pwd", "code", "password", "p", "access_code"]:
            if key in params and params[key]:
                pwd = params[key][0].strip()
                if pwd:
                    return pwd
    except Exception:
        pass
    if context_text:
        patterns = [
            r"提取码[:：\s]*([a-zA-Z0-9]{4,8})",
            r"访问码[:：\s]*([a-zA-Z0-9]{4,8})",
            r"密码[:：\s]*([a-zA-Z0-9]{4,8})",
            r"code[:：\s]*([a-zA-Z0-9]{4,8})",
            r"pwd[:：\s]*([a-zA-Z0-9]{4,8})",
        ]
        for pattern in patterns:
            match = re.search(pattern, context_text, re.IGNORECASE)
            if match:
                return match.group(1).strip()
    return ""


# ============================================================================
# 资源名解析器（与原插件相同）
# ============================================================================

class ResourceParser:
    """资源名解析器"""

    RESOLUTION_PATTERNS = [
        (r"\b(8K|7680[Pp]|4320[Pp])\b", "8K"),
        (r"\b(4K|2160[Pp]|UHD)\b", "4K"),
        (r"\b(2K|1440[Pp]|QHD)\b", "2K"),
        (r"\b1080[Pp]\b", "1080P"),
        (r"\b720[Pp]\b", "720P"),
        (r"\b576[Pp]\b", "576P"),
        (r"\b480[Pp]\b", "480P"),
    ]

    SOURCE_PATTERNS = [
        (r"\bWEB[ ._-]?DL\b", "WEB-DL"),
        (r"\bWEBRip\b", "WEBRip"),
        (r"\bBlu[ ._-]?Ray\b", "BluRay"),
        (r"\bBDRip\b", "BDRip"),
        (r"\bHDTV\b", "HDTV"),
        (r"\b(?:AISR|AIRS)\b", "AISR"),
        (r"\bRemux\b", "Remux"),
        (r"\bDVD\b", "DVD"),
        (r"\bTS\b", "TS"),
        (r"\bTC\b", "TC"),
        (r"\bCAM\b", "CAM"),
    ]

    CODEC_PATTERNS = [
        (r"\b(?:H[ ._-]?265|x265)\b", "H265"),
        (r"\bHEVC\b", "H265"),
        (r"\b(?:H[ ._-]?264|x264)\b", "H264"),
        (r"\bAVC\b", "H264"),
        (r"\bAV1\b", "AV1"),
        (r"\bVP9\b", "VP9"),
    ]

    HDR_PATTERNS = [
        r"\b(?:Dolby[ ._-]?Vision|DoVi)\b",
        r"\bDV\b",
        r"\bHDR10\+\b",
        r"\bHDR10\b",
        r"\bHDR\b",
        r"\bHLG\b",
    ]

    AUDIO_PATTERNS = [
        r"\bDolby\.?Atmos\b",
        r"\bAtmos\b",
        r"\bTrueHD\b",
        r"\bDTS-?X\b",
        r"\bDTS-?HD\.?MA\b",
        r"\bDTS\b",
        r"\bDDP?(?:[ ._-]?\d(?:\.\d)?)?\b",
        r"\bDD\+\b",
        r"\bDD5\.1\b",
        r"\bAAC\b",
        r"\bFLAC\b",
    ]

    LANG_PATTERNS = [
        (r"(?:国语|国粤|粤语|普通话|中文|简体|繁体|中字|简繁|简英|繁英)", "中文"),
        (r"(?:英语|English|英字)", "英语"),
        (r"(?:日语|日文|日字)", "日语"),
        (r"(?:韩语|韩文|韩字)", "韩语"),
    ]

    SIZE_PATTERN = r"(\d+(?:\.\d+)?)\s*(TB|GB|MB|KB|T|G|M|K)\b"

    @classmethod
    def parse(cls, resource_name: str) -> dict[str, Any]:
        """解析资源名"""
        if not resource_name:
            return {}

        result = {
            "title": "",
            "year": "",
            "resolution": "",
            "source": "",
            "video_codec": "",
            "hdr": [],
            "audio": [],
            "lang": [],
            "size_gb": "",
            "season": "",
            "episode": "",
            "media_type": "movie"
        }

        clean_name = resource_name.replace("_", " ").replace(".", " ")
        # Keep punctuation for codec/audio tokens such as H.265 and DDP5.1.
        signal_name = resource_name.replace("_", " ")

        for pattern, resolution in cls.RESOLUTION_PATTERNS:
            if re.search(pattern, signal_name, re.IGNORECASE):
                result["resolution"] = resolution
                break

        for pattern, source in cls.SOURCE_PATTERNS:
            if re.search(pattern, signal_name, re.IGNORECASE):
                result["source"] = source
                break

        for pattern, codec in cls.CODEC_PATTERNS:
            if re.search(pattern, signal_name, re.IGNORECASE):
                result["video_codec"] = codec
                break

        for pattern in cls.HDR_PATTERNS:
            match = re.search(pattern, signal_name, re.IGNORECASE)
            if match:
                hdr_type = match.group(0).replace(".", "")
                # Preserve Dolby Vision profile details (for example DoVi P5)
                # so the version field remains useful after forwarding.
                if hdr_type.lower() in {"dovi", "dolbyvision"}:
                    profile = re.search(r"\bP[0-9]+(?:\.[0-9]+)?\b", signal_name, re.IGNORECASE)
                    if profile:
                        hdr_type = f"DoVi {profile.group(0).upper()}"
                if hdr_type not in result["hdr"]:
                    result["hdr"].append(hdr_type)

        for pattern in cls.AUDIO_PATTERNS:
            match = re.search(pattern, signal_name, re.IGNORECASE)
            if match:
                audio_type = match.group(0)
                audio_type = re.sub(r"^DDP\s*([0-9]+)([0-9])$", r"DDP \1.\2", audio_type, flags=re.IGNORECASE)
                audio_type = audio_type.replace(".", ".")
                if audio_type not in result["audio"]:
                    result["audio"].append(audio_type)

        for pattern, lang in cls.LANG_PATTERNS:
            if re.search(pattern, signal_name, re.IGNORECASE):
                if lang not in result["lang"]:
                    result["lang"].append(lang)

        size_match = re.search(cls.SIZE_PATTERN, clean_name, re.IGNORECASE)
        if size_match:
            size_value = float(size_match.group(1))
            size_unit = size_match.group(2).upper()[0]
            if size_unit == "T":
                size_gb = size_value * 1024
            elif size_unit == "G":
                size_gb = size_value
            elif size_unit == "M":
                size_gb = size_value / 1024
            elif size_unit == "K":
                size_gb = size_value / 1048576
            else:
                size_gb = 0
            if size_gb > 0:
                result["size_gb"] = f"{size_gb:.2f}"

        season_episode_match = re.search(r"\bS(\d{1,2})E(\d{1,4})\b", clean_name, re.IGNORECASE)
        if season_episode_match:
            result["season"] = f"S{season_episode_match.group(1).zfill(2)}"
            result["episode"] = f"E{season_episode_match.group(2).zfill(2)}"
            result["media_type"] = "tv"

        year_match = re.search(r"\b(19\d{2}|20\d{2}|21\d{2})\b", clean_name)
        if year_match:
            result["year"] = year_match.group(1)

        title = clean_name
        if result["year"]:
            title = re.sub(rf"\b{result['year']}\b", "", title)
        if result["resolution"]:
            title = re.sub(rf"\b{result['resolution']}\b", "", title, flags=re.IGNORECASE)
        if result["source"]:
            title = re.sub(rf"\b{result['source']}\b", "", title, flags=re.IGNORECASE)
        title = re.sub(r"\s+", " ", title).strip()
        result["title"] = title

        return result


# ============================================================================
# Re0ToFCloudPanPlugin (影巢到 FCloudPan 转发插件)
# ============================================================================

class Re0ToFCloudPanPlugin(PluginBase):
    """
    影巢到 FCloudPan 资源转发插件

    流程：
    1. 从 re0.me 解析资源信息
    2. 调用 FCloudPan API 发布资源
    """

    id = "re0_to_fcloudpan"
    name = "Studio 转发助手"
    description = "从 Studio / Telegram 公开频道转发资源到 FCloudPan"
    version = "1.1.0"
    panel_enabled = False

    def _fcloudpan_connection(self) -> tuple[str, str]:
        """读取 FCloudPan 插件的统一连接配置，兼容旧版转发配置。"""
        own_config = self._get_config()
        base_url = str(own_config.get("fcloudpan_base_url") or "https://fcloudpan.com").strip()
        api_key = self._fcloudpan_api_key()
        try:
            from app import plugins as plugin_registry
            fcloudpan = plugin_registry._registry.get("fcloudpan")
            if fcloudpan is None:
                from .request_quick_import_patch import FCloudPanPlugin
                fcloudpan = FCloudPanPlugin()
            if fcloudpan is not None:
                shared_config = fcloudpan._get_config()
                shared_base_url = str(shared_config.get("base_url") or "").strip()
                shared_token = fcloudpan._token()
                if shared_base_url:
                    base_url = shared_base_url
                if shared_token:
                    api_key = shared_token
        except Exception:
            logger.debug("读取统一 FCloudPan 配置失败，继续使用旧版转发配置", exc_info=True)
        return base_url, api_key

    def _encrypt_config_fields(self, config: dict[str, Any]) -> dict[str, Any]:
        """加密敏感配置字段"""
        from .studio_rss_executor import settings
        settings({**self._get_config(), **config})
        encrypted = config.copy()
        if 'rss_telegram_channels' in encrypted:
            from .telegram_forward_source import normalize_channels
            encrypted['rss_telegram_channels'] = '\n'.join('@' + name for name in normalize_channels(encrypted['rss_telegram_channels']))

        if "fcloudpan_api_key" in encrypted and encrypted["fcloudpan_api_key"]:
            if not encrypted["fcloudpan_api_key"].startswith(("gAAAA", "ENC2:")):
                encrypted["fcloudpan_api_key"] = self.encrypt_field(encrypted["fcloudpan_api_key"])

        return encrypted

    def get_config_schema(self):
        """配置界面 schema"""
        return [
            {
                "key": "default_price_points",
                "label": "默认定价（网盘积分）",
                "type": "number",
                "default": 10,
                "required": False,
                "help": "发布资源的默认定价，0 为免费"
            },
            {
                "key": "auto_publish",
                "label": "影巢自动发布",
                "type": "boolean",
                "default": False,
                "required": False,
                "help": "解析完成后自动发布到 FCloudPan（慎用）"
            },
            {
                "key": "rss_telegram_enabled", "label": "启用 Telegram 频道来源",
                "type": "boolean", "default": True, "required": False,
                "help": "默认持续监控 Telegram；独立于自动发布、定时和每日额度。"
            },
            {
                "key": "rss_telegram_channels", "label": "Telegram 公开频道",
                "type": "textarea", "default": DEFAULT_CHANNEL_TEXT, "required": False,
                "placeholder": "@channel_one\nhttps://t.me/channel_two",
                "help": "默认 QukanMovie、Lsp115，可自行增删。每行一个，最多 20 个；支持 @用户名、t.me/频道名和 t.me/s/频道名。不支持私密邀请或消息链接。"
            },
            {"key": "rss_telegram_poll_interval", "label": "Telegram 轮询间隔（秒）", "type": "number", "default": 60, "required": False, "help": "30–3600 秒；持续监控，无每日或批次发布上限"},
            {
                "key": "rss_telegram_limit", "label": "首次接入读取最近消息数",
                "type": "number", "default": 20, "required": False,
                "help": "仅首次接入读取最近 1–100 条，默认 20；后续持续增量抓取，不设每日或批次发布上限。"
            },
            {
                "key": "rss_tmdb_trending",
                "label": "订阅：TMDB 热门",
                "type": "boolean",
                "default": False,
                "required": False,
                "help": "优先处理 TMDB 热门；无可用资源或已存在时转到新增资源补位"
            },
            {
                "key": "rss_new_resources",
                "label": "订阅：新增资源",
                "type": "boolean",
                "default": False,
                "required": False,
                "help": "仅在 TMDB 热门不足每日总额度时用于补位"
            },
            {
                "key": "rss_schedule_time",
                "label": "每日执行时间",
                "type": "text",
                "default": "09:00",
                "required": False,
                "help": "北京时间（Asia/Shanghai），格式 HH:MM"
            },
            {
                "key": "rss_daily_limit",
                "label": "影巢每日发布上限（TG 不受限）",
                "type": "number",
                "default": 10,
                "required": False,
                "help": "仅限制影巢 TMDB 热门与新增资源。Telegram 独立持续监控，不受此额度和每日时间限制。"
            },
            {"key": "rss_unlock_points_limit", "label": "单条解锁费用上限", "type": "number", "default": 0,
             "help": "0 仅处理免费、已解锁或会员免费资源；沿用官方解锁限速"},
            {"key": "rss_include_keywords", "label": "包含关键词", "type": "text", "default": "",
             "help": "逗号分隔，命中任意一个；留空不限"},
            {"key": "rss_exclude_keywords", "label": "排除关键词", "type": "text", "default": "",
             "help": "逗号分隔，命中任意一个即跳过"}
        ]

    def _fcloudpan_api_key(self) -> str:
        """解密 FCloudPan API Key"""
        encrypted = self._get_config().get("fcloudpan_api_key", "")
        if not encrypted:
            return ""
        if encrypted.startswith(("gAAAA", "ENC2:")):
            return self.decrypt_field(encrypted)
        return encrypted

    def build_publish_payload(self, data: dict[str, Any]) -> dict[str, Any]:
        """Map validated resource data to the provider's documented POST /api/cloud."""
        parsed = data.get('parsed') or {}
        media_type = str(data.get('media_type') or parsed.get('media_type') or 'movie').upper()
        if media_type not in {'MOVIE', 'TV'}:
            raise ValueError('请选择电影或剧集')
        tmdb_id = int(data.get('tmdb_id') or 0)
        if tmdb_id <= 0:
            raise ValueError('缺少明确的 TMDB ID，不能猜测影视归属')
        share_url = str(data.get('share_url') or '').strip()
        share = urlparse(share_url)
        disk = disk_info_of(share_url)
        providers = {'115':'ONE_ONE_FIVE','123':'ONE_TWO_THREE','夸克':'QUARK','阿里':'ALIYUN',
                     '百度':'BAIDU','迅雷':'XUNLEI','光鸭':'GUANGYA'}
        provider = providers.get((disk or {}).get('source'))
        if not provider or share.scheme not in {'https','http'} or share.username or share.password:
            raise ValueError('分享链接格式或网盘类型不受支持')
        price = int(data.get('price_points', self._get_config().get('default_price_points', 10)))
        if not 0 <= price <= 100:
            raise ValueError('定价必须是 0–100 的整数')
        title = str(data.get('resource_name') or data.get('movie_title') or parsed.get('title') or '').strip()
        if not title:
            raise ValueError('缺少资源标题')
        # FCloudPan's description is the movie/series synopsis.  The caller
        # may use any of the common names returned by TMDB or the request UI;
        # never append an internal source marker to the public description.
        description = str(
            data.get('overview')
            or data.get('synopsis')
            or data.get('movie_overview')
            or data.get('description')
            or ''
        ).strip()
        resolution = str(parsed.get('resolution') or '')
        resolution = {'4K':'2160P','2K':'1440P','8K':'4320P'}.get(resolution,resolution)
        source_label = str(parsed.get('source') or '')
        if not source_label:
            version_parts = [str(x) for x in (parsed.get('hdr') or []) if x]
            if parsed.get('video_codec'):
                version_parts.append(str(parsed['video_codec']))
            source_label = ' / '.join(version_parts)
        return {
            'mediaType': media_type, 'tmdbId': tmdb_id, 'title': title[:120],
            'description': description[:2000], 'provider': provider,
            'shareUrl': clean_share_url(share_url),
            'accessCode': str(data.get('access_code') or extract_pwd(share_url)),
            'price': price, 'resolutions': resolution,
            'sourceLabel': source_label, 'sourcePlatform': str(parsed.get('source_platform') or ''),
            'videoTags': [str(x) for x in (parsed.get('hdr') or [])] + ([parsed['video_codec']] if parsed.get('video_codec') else []),
            'audioTags': [str(x) for x in (parsed.get('audio') or [])],
            'languages': ', '.join(str(x) for x in (parsed.get('lang') or [])),
            'sizeLabel': (str(parsed['size_gb'])+' GB') if parsed.get('size_gb') else '',
        }

    async def publish_to_fcloudpan(self, data: dict[str, Any]) -> dict[str, Any]:
        base_url, api_key = self._fcloudpan_connection()
        if not api_key:
            return {'success':False, 'message':'请配置 FCloudPan 写入 Key', 'resource_id':None}
        try:
            payload = self.build_publish_payload(data)
        except (ValueError, TypeError) as exc:
            return {'success':False,'message':str(exc),'resource_id':None}
        base = urlparse(base_url)
        if base.scheme not in {'http','https'} or not base.netloc or base.username or base.password:
            return {'success':False,'message':'FCloudPan API 地址无效','resource_id':None}
        target = base_url.rstrip('/') + '/api/cloud'
        page_url = base_url.rstrip('/') + '/cloud/' + payload['mediaType'].lower() + '/' + str(payload['tmdbId'])
        # No automatic retries for publication. A timed-out write may still have succeeded.
        digest_input = [base_url, hashlib.sha256(api_key.encode()).hexdigest(),payload['mediaType'],
                        payload['tmdbId'],payload['provider'],payload['shareUrl'].split('?')[0]]
        key = hashlib.sha256(json.dumps(digest_input,ensure_ascii=False).encode()).hexdigest()
        with sqlite3.connect(SYSTEM_DB_PATH,timeout=10) as conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS studio_forward_jobs (
                fingerprint TEXT PRIMARY KEY, title TEXT, status TEXT, resource_id TEXT,
                resource_url TEXT, message TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP)""")
            conn.execute('BEGIN IMMEDIATE')
            row=conn.execute('SELECT status,resource_id,resource_url FROM studio_forward_jobs WHERE fingerprint=?',(key,)).fetchone()
            if row and row[0]=='published':
                return {'success':True,'already_published':True,'message':'这条资源已由插件发布，未重复提交','resource_id':row[1],'resource_url':row[2]}
            if row and row[0] in {'publishing','unknown'}:
                return {'success':False,'message':'上次发布结果尚待确认，已阻止重复提交','resource_id':row[1],'resource_url':row[2]}
            conn.execute("INSERT INTO studio_forward_jobs(fingerprint,title,status,resource_url) VALUES(?,?,'publishing',?) ON CONFLICT(fingerprint) DO UPDATE SET status='publishing',message='',updated_at=CURRENT_TIMESTAMP",(key,payload['title'],page_url))

        def finish(status, message, resource_id=None):
            with sqlite3.connect(SYSTEM_DB_PATH,timeout=10) as conn:
                conn.execute('UPDATE studio_forward_jobs SET status=?,message=?,resource_id=?,updated_at=CURRENT_TIMESTAMP WHERE fingerprint=?',
                             (status,message,resource_id,key))

        def request_publish():
            from urllib.request import Request as UrlRequest
            from urllib.error import HTTPError
            from .request_quick_import_patch import _project_urlopen
            req=UrlRequest(target,data=json.dumps(payload,ensure_ascii=False).encode(),method='POST',headers={
                'Authorization':'Bearer '+api_key, 'Content-Type':'application/json',
                'Accept':'application/json','User-Agent':'Mozilla/5.0 EmbyPulse/1.0'})
            try:
                with _project_urlopen(req,timeout=30) as response:
                    return response.status,json.loads(response.read().decode())
            except HTTPError as exc:
                try: result=json.loads(exc.read().decode())
                except (ValueError,UnicodeError): result={'message':'FCloudPan 返回 HTTP '+str(exc.code)}
                return exc.code,result

        try:
            http_status, result = await asyncio.to_thread(request_publish)
            if not isinstance(result,dict):
                raise ValueError('发布接口返回非 JSON 对象')
            if not 200 <= http_status < 300 or result.get('code',0) not in (0,'0'):
                message=str(result.get('message') or 'FCloudPan 发布失败')[:500]
                finish('unknown' if http_status >= 500 else 'failed',message)
                logger.warning('[STUDIO-FORWARD] publish failed HTTP=%s code=%s',http_status,result.get('code'))
                return {'success':False,'message':message,'http_status':http_status,'provider_code':result.get('code'),'resource_id':None}
            remote=result.get('data') if isinstance(result.get('data'),dict) else result
            resource_id=str(remote.get('id') or remote.get('resource_id') or '') or None
            finish('published','FCloudPan 已确认发布成功',resource_id)
            try:
                self.log('资源已发布：'+payload['title'], level='info', notify=False)
            except Exception:
                pass
            try:
                from app import plugins as plugin_registry
                card_plugin = plugin_registry._registry.get('fcloudpan')
                if card_plugin is not None and card_plugin is not self:
                    card_plugin.log('资源已发布：' + payload['title'], level='info', notify=False)
            except Exception:
                pass
            logger.info('[STUDIO-FORWARD] published tmdb=%s resource_id=%s',payload['tmdbId'],resource_id)
            return {'success':True,'message':str(result.get('message') or '资源已成功发布到 FCloudPan'),
                    'resource_id':resource_id,'resource_url':page_url,'price_points':payload['price']}
        except Exception as exc:
            finish('unknown','请求异常 '+type(exc).__name__+'；请核验发布结果，勿重复提交')
            logger.warning('[STUDIO-FORWARD] outcome unknown: %s',type(exc).__name__)
            return {'success':False,'message':'发布响应未确认（'+type(exc).__name__+'），请核验资源管理页，勿重复提交','resource_id':None,'resource_url':page_url}


# ============================================================================
# FastAPI Router
# ============================================================================

def create_router(plugin: Re0ToFCloudPanPlugin) -> APIRouter:
    """创建 FastAPI 路由"""
    router = APIRouter(prefix="/api/plugins/re0-forwarder", tags=["re0-forwarder"], dependencies=[Depends(require_admin)])

    @router.get("/status")
    def get_status(request: Request):
        """检查插件配置状态"""
        cfg = plugin._get_config()
        base_url, api_key = plugin._fcloudpan_connection()
        return {
            "configured": bool(base_url and api_key),
            "fcloudpan_url": base_url,
            "has_api_key": bool(api_key),
            "auto_publish": cfg.get("auto_publish", False),
            "default_price": cfg.get("default_price_points", 10),
        }

    @router.post("/parse-and-forward")
    async def parse_and_forward(request: Request, data: dict = None):
        """
        解析 re0.me 资源并转发到 FCloudPan

        Request Body:
        {
            "re0_url": "https://re0.me/resource/movies/xxx",  # re0.me 资源页 URL
            "share_url": "https://115.com/s/xxx",  # 网盘分享链接
            "resource_name": "电影名.2026.2160P.mkv",  # 资源名称
            "context_text": "提取码：1234",  # 页面上下文（可选）
            "movie_title": "电影名",  # 影片名（可选，优先级高于解析）
            "year": "2026",  # 年份（可选）
            "overview": "影视简介",  # TMDB/影视简介（可选）
            "price_points": 10  # 定价（可选，默认使用配置）
        }

        Response:
        {
            "success": True/False,
            "message": "...",
            "parsed": { 解析结果 },
            "published": True/False,
            "resource_id": "..."  # FCloudPan 资源 ID（如已发布）
        }
        """
        if not data:
            return JSONResponse({"error": "缺少请求数据"}, status_code=400)

        cfg = plugin._get_config()
        share_url = data.get("share_url", "")
        resource_name = data.get("resource_name", "")
        context_text = data.get("context_text", "")
        movie_title = data.get("movie_title", "")
        year = data.get("year", "")
        price_points = data.get("price_points", cfg.get("default_price_points", 10))

        # 1. 识别网盘类型
        disk_info = disk_info_of(share_url)
        if not disk_info:
            return JSONResponse({"error": "不支持的网盘链接"}, status_code=400)

        # 2. 提取提取码
        access_code = extract_pwd(share_url, context_text)

        # 3. 解析资源名
        parsed = ResourceParser.parse(resource_name)

        # 4. 覆盖用户指定的字段
        if movie_title:
            parsed["title"] = movie_title
        if year:
            parsed["year"] = year

        # 5. 构建转发数据
        forward_data = {
            "movie_title": parsed["title"],
            "year": parsed["year"],
            "share_url": clean_share_url(share_url),
            "access_code": access_code,
            "disk_source": disk_info["source"],
            "parsed": parsed,
            "price_points": price_points,
            "tmdb_id": data.get('tmdb_id'),
            "media_type": data.get('media_type') or parsed.get('media_type'),
            "resource_name": resource_name,
            "re0_url": data.get('re0_url'),
            "description": (
                data.get('overview')
                or data.get('synopsis')
                or data.get('movie_overview')
                or data.get('description')
                or ''
            ),
        }

        # 6. 判断是否自动发布
        auto_publish = cfg.get("auto_publish", False)
        published = False
        resource_id = None

        if auto_publish and data.get('publish', True):
            try:
                result = await plugin.publish_to_fcloudpan(forward_data)
                published = result.get("success", False)
                resource_id = result.get("resource_id")
                if not published:
                    return dict(result, published=False, parsed=parsed)
            except Exception as e:
                logger.error(f"Auto publish failed: {e}")
                return {'success':False,'published':False,'message':'发布异常：'+type(e).__name__}

        return {
            "success": True,
            "message": "解析完成" + ("并已发布" if published else "，等待人工确认发布"),
            "parsed": parsed,
            "disk_source": disk_info["source"],
            "access_code": access_code,
            "published": published,
            "resource_id": resource_id,
            "resource_url": result.get('resource_url') if published else None,
        }

    return router


# ============================================================================
# 插件安装函数
# ============================================================================

def install_re0_to_fcloudpan_plugin(app) -> bool:
    """
    安装影巢转发插件到 EmbyPulse

    Args:
        app: FastAPI 应用实例

    Returns:
        True if successful, False otherwise
    """
    try:
        # 直接通过 sys.modules 获取已加载的 plugins 模块，避免循环导入
        import sys
        plugins = sys.modules.get('app.plugins')
        if plugins is None:
            logger.error("Failed to install Re0ToFCloudPan plugin: app.plugins module not loaded")
            return False

        plugin = plugins._registry.get('re0_to_fcloudpan')
        if plugin is None:
            plugin = Re0ToFCloudPanPlugin()
            plugins._registry[plugin.id] = plugin
            router = create_router(plugin)
            plugin.router = router
            app.include_router(router)
        with sqlite3.connect(SYSTEM_DB_PATH, timeout=10) as conn:
            row = conn.execute('SELECT enabled FROM plugin_state WHERE plugin_id=?', (plugin.id,)).fetchone()
        if row and row[0]: plugin.enable()
        from .studio_rss_executor import install
        install(app, plugin)

        logger.info("Re0ToFCloudPan plugin installed successfully")
        return True

    except Exception as e:
        logger.error(f"Failed to install Re0ToFCloudPan plugin: {e}")
        return False
