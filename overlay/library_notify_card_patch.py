"""Compact, editable Telegram library cards; preserve the existing delivery pipeline."""
from __future__ import annotations

import html
import logging
import re
import threading
import time
from collections.abc import Mapping
from contextvars import ContextVar
from functools import wraps
from typing import Any

log = logging.getLogger(__name__)
VERSION = "v322-notify-title"
KEYS = {"library_new_episode", "library_new_item"}
DEFAULT_CARD_TEMPLATE = """<b>✅ 入库完成 · {card_title}</b>
{episode_line}
{rating_line}
{quality_line}
{file_line}
{tags_line}

{overview_block}"""
_FRAME: ContextVar[Any] = ContextVar("ep_library_card", default=None)
_INSTALLED = False
_TMDB_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_CACHE_LOCK = threading.Lock()
_TOKEN = re.compile(r"\{([A-Za-z0-9_]+)\}")


def text(value: Any, limit: int = 180) -> str:
    value = re.sub(r"</?(?:p|br|div|span|b|strong|i|em|a|ul|ol|li)(?:\s[^>]*)?/?>", " ", str(value or ""), flags=re.I)
    value = re.sub(r"\s+", " ", html.unescape(value)).strip()
    return value if len(value) <= limit else value[:limit - 1].rstrip() + "…"


def esc(value: Any, limit: int = 180) -> str:
    return html.escape(text(value, limit), quote=False)


def utf16len(value: str) -> int:
    return len(value.encode("utf-16-le")) // 2


def _positive(value: Any) -> int:
    try:
        return max(0, int(value)) if not isinstance(value, bool) else 0
    except (TypeError, ValueError, OverflowError):
        return 0


def _rows(value: Any) -> list[dict[str, Any]]:
    return [dict(v) for v in value if isinstance(v, Mapping)] if isinstance(value, (list, tuple)) else []


def _pieces(values: list[Any], limit: int = 60) -> str:
    return " · ".join(text(v, limit) for v in values if text(v, limit))


def _ranges(values: set[int]) -> str:
    groups: list[str] = []
    start = last = None
    for n in sorted(values):
        if start is None:
            start = last = n
        elif n == last + 1:
            last = n
        else:
            groups.append(f"E{start:02d}" + (f"-E{last:02d}" if last != start else ""))
            start = last = n
    if start is not None:
        groups.append(f"E{start:02d}" + (f"-E{last:02d}" if last != start else ""))
    return "/".join(groups)


def _episode_info(episodes: list[dict[str, Any]]) -> tuple[str, dict[int, set[int]]]:
    seasons: dict[int, set[int]] = {}
    for item in episodes:
        season = _positive(item.get("ParentIndexNumber"))
        if item.get("ParentIndexNumber") is None:
            season = 1
        first = _positive(item.get("IndexNumber"))
        last = max(first, _positive(item.get("IndexNumberEnd")))
        if first and last - first <= 1000:
            seasons.setdefault(season, set()).update(range(first, last + 1))
    return "、".join(f"S{s:02d}{_ranges(v)}" for s, v in sorted(seasons.items())), seasons


def _size(items: list[dict[str, Any]]) -> str:
    total = 0
    for item in items:
        source = next(iter(_rows(item.get("MediaSources"))), {})
        n = _positive(source.get("Size") or item.get("Size"))
        # A tiny local .strm pointer is not the size of the remote movie.
        if not n or (str(item.get("Path", "")).lower().endswith(".strm") and n < 1024 * 1024):
            return ""
        total += n
    if not total:
        return ""
    for unit in ["B", "K", "M", "G", "T"]:
        if total < 1024 or unit == "T":
            return f"{total:.2f}".rstrip("0").rstrip(".") + unit
        total /= 1024
    return ""


def card_variables(data: Mapping[str, Any], event: str, hints: Mapping[str, Any] | None = None,
                   extras: Mapping[str, Any] | None = None) -> dict[str, str]:
    hints, extras = dict(hints or {}), dict(extras or {})
    if event == "episode":
        episodes = _rows(data.get("episodes"))
        meta = dict(data.get("series_info") or {})
        item = episodes[0] if episodes else {}
        name = meta.get("Name") or item.get("SeriesName") or hints.get("series_name") or "未知剧集"
        unique: dict[str, dict[str, Any]] = {}
        for index, ep in enumerate(episodes):
            unique.setdefault(str(ep.get("Id") or f"index:{index}"), ep)
        items = list(unique.values())
    else:
        meta = item = dict(data)
        name = meta.get("Name") or hints.get("name") or "未知条目"
        items = [] if meta.get("Type") in {"Series", "Season", "Folder"} else [item]
        episodes = []
    year = text(meta.get("ProductionYear") or hints.get("year"), 8)
    title = text(name, 100)
    if re.fullmatch(r"(?:18|19|20|21)\d{2}", year) and not re.search(rf"[（(]{year}[）)]", title):
        title += f" ({year})"
    episode_code, seasons = _episode_info(episodes)
    episode_line = ""
    if event == "episode":
        counts = extras.get("season_counts") or meta.get("SeasonEpisodeCounts") or {}
        total = _positive(counts.get(str(next(iter(seasons))), counts.get(next(iter(seasons)), 0))) if len(seasons) == 1 else 0
        max_episode = max(next(iter(seasons.values()))) if len(seasons) == 1 else 0
        detail = f"本季共 {total} 集" if total and total >= max_episode else f"本次入库 {sum(len(v) for v in seasons.values()) or len(items)} 集"
        episode_line = "📺 " + _pieces([episode_code, detail], 100)
    rating = meta.get("CommunityRating") or hints.get("rating")
    try:
        rating = f"{float(rating):.1f}" if float(rating) > 0 else ""
    except (TypeError, ValueError):
        rating = ""
    countries = meta.get("ProductionLocations") or extras.get("countries") or []
    if isinstance(countries, str):
        countries = [countries]
    country_names = {"CN": "中国", "China": "中国", "JP": "日本", "Japan": "日本", "KR": "韩国", "South Korea": "韩国", "US": "美国", "United States of America": "美国", "GB": "英国", "United Kingdom": "英国"}
    region = " / ".join(country_names.get(text(v, 40), text(v, 40)) for v in countries[:3])
    category = meta.get("LibraryName") or extras.get("library") or ("剧集" if event == "episode" or meta.get("Type") in {"Series", "Season", "Episode"} else "电影")
    source = next(iter(_rows(item.get("MediaSources"))), {})
    streams = _rows(item.get("MediaStreams")) or _rows(source.get("MediaStreams"))
    video = next((s for s in streams if str(s.get("Type", "")).lower() == "video"), {})
    height, width = _positive(video.get("Height")), _positive(video.get("Width"))
    quality = "2160p" if height >= 2000 or width >= 3800 else "1080p" if height >= 1000 or width >= 1900 else f"{height}p" if height else text(hints.get("quality"), 20)
    if quality == "4K":
        quality = "2160p"
    codec = text(video.get("Codec") or hints.get("video_codec"), 16).upper()
    codec = {"HEVC": "H265", "H.265": "H265", "X265": "H265", "H.264": "H264", "X264": "H264", "AVC": "H264"}.get(codec, codec)
    group = text(item.get("ReleaseGroup") or meta.get("ReleaseGroup"), 30)
    if not group:
        filename = str(item.get("Path") or "").replace("\\", "/").rsplit("/", 1)[-1].split("?", 1)[0]
        match = re.search(r"-([A-Za-z][A-Za-z0-9]{1,19})\.(?:mkv|mp4|ts|strm)$", filename, re.I)
        group = match.group(1) if match else ""
    quality_line = _pieces([_pieces([quality, codec]).replace(" · ", " "), group, _size(items)])
    mode = text(data.get("TransferType") or item.get("TransferType") or data.get("transfer_type"), 20)
    mode = {"copy": "复制", "move": "移动", "hardlink": "硬链接", "symlink": "软链接"}.get(mode.lower(), mode)
    file_line = "📦 " + _pieces([f"入库 {len(items)} 个文件", mode]) if items else ""
    tags: list[str] = []
    for value in [name, *(meta.get("Genres") or [])[:4]]:
        tag = re.sub(r"[^\w\u3400-\u9fff]+", "_", text(value, 32), flags=re.UNICODE).strip("_")
        if tag and tag not in tags:
            tags.append(tag)
    overview = text(meta.get("Overview") or item.get("Overview") or hints.get("overview"), 650)
    if overview in {"暂无简介...", "暂无简介", "暂无剧情简介"}:
        overview = ""
    defaults = {"series_name": name, "name": name, "year": year, "rating": rating or "暂无评分",
                "episode_info": episode_code, "quality": quality, "quality_icon": "📺" if event == "episode" else "🎬",
                "video_codec": codec, "audio_codec": "", "resolution": f"{width}×{height}" if width and height else "",
                "hdr": "", "type_icon": "📺" if event == "episode" else "🎬",
                "type_cn": "剧集" if event == "episode" else "电影", "time": time.strftime("%Y-%m-%d %H:%M")}
    values = {k: esc(v, 700) for k, v in {**defaults, **hints}.items()}
    values.update(card_title=esc(title, 200), episode_line=esc(episode_line, 180),
                  rating_line=esc("⭐ " + _pieces([rating, category, region]), 180),
                  quality_line=esc("💿 " + quality_line, 150) if quality_line else "",
                  file_line=esc(file_line, 100), tags_line=esc(" ".join("#" + t for t in tags), 180),
                  overview=esc(overview, 650), overview_block="<blockquote expandable>" + esc(overview, 650) + "</blockquote>" if overview else "")
    return values


def render_card(template: str, values: Mapping[str, str]) -> str:
    def render(v: Mapping[str, str]) -> str:
        result = _TOKEN.sub(lambda m: str(v.get(m[1], m[0])), str(template))
        result = "\n".join(line.rstrip() for line in result.splitlines() if line.strip() or line == "")
        result = re.sub(r"\n{3,}", "\n\n", result).strip()
        # Remove empty optional-field lines but retain one gap before overview.
        return re.sub(r"\n\n+(?=[^<])", "\n", result)
    v = dict(values)
    result = render(v)
    raw_overview = html.unescape(v.get("overview", ""))
    while utf16len(result) > 1024 and raw_overview:
        excess = utf16len(result) - 1024
        raw_overview = raw_overview[:max(0, len(raw_overview) - max(16, excess))].rstrip("…")
        overview = html.escape(raw_overview + "…", quote=False) if raw_overview else ""
        v["overview"] = overview
        v["overview_block"] = "<blockquote expandable>" + overview + "</blockquote>" if overview else ""
        result = render(v)
    if utf16len(result) > 1024:
        plain = html.unescape(re.sub(r"<[^>]*>", "", result))
        while utf16len(html.escape(plain, quote=False) + "…") > 1024:
            plain = plain[:-1]
        result = html.escape(plain, quote=False).rstrip() + "…"
    return result


def _runtime_extras(module: Any, frame: dict[str, Any]) -> dict[str, Any]:
    data, event = frame["data"], frame["event"]
    meta = dict(data.get("series_info") or {}) if event == "episode" else data
    result: dict[str, Any] = {}
    try:
        from .playback_library_filter_patch import _runtime_resolver
        item = dict((_rows(data.get("episodes")) or [{}])[0]) if event == "episode" else data
        resolver = _runtime_resolver()
        library_id = resolver.resolve({"Item": item})
        result["library"] = next((x.name for x in resolver.libraries() if x.library_id == library_id), "")
    except Exception:
        pass
    tmdb = str((meta.get("ProviderIds") or {}).get("Tmdb") or "")
    key = module.cfg.get("tmdb_api_key")
    if event != "episode" or not tmdb.isdigit() or not key:
        return result
    with _CACHE_LOCK:
        cached = _TMDB_CACHE.get(tmdb)
    if cached and cached[0] > time.monotonic():
        return {**result, **cached[1]}
    details: dict[str, Any] = {}
    try:
        proxy = module.cfg.get("proxy_url")
        response = module.requests.get(f"https://api.themoviedb.org/3/tv/{tmdb}",
            params={"api_key": key, "language": "zh-CN"}, timeout=(2, 3),
            proxies={"http": proxy, "https": proxy} if proxy else None)
        try:
            response.raise_for_status()
            info = response.json()
        finally:
            response.close()
        details = {"season_counts": {str(s["season_number"]): s["episode_count"] for s in info.get("seasons", []) if "season_number" in s and "episode_count" in s},
                   "countries": [x.get("iso_3166_1") or x.get("name") for x in info.get("production_countries", [])] or info.get("origin_country", [])}
    except Exception as exc:
        log.info("[EP-NOTIFY-CARD] optional_metadata_unavailable error=%s", type(exc).__name__)
    with _CACHE_LOCK:
        _TMDB_CACHE[tmdb] = (time.monotonic() + (21600 if details else 300), details)
        while len(_TMDB_CACHE) > 128:
            _TMDB_CACHE.pop(next(iter(_TMDB_CACHE)))
    return {**result, **details}


def _caption(module: Any, original: Any) -> str:
    frame = _FRAME.get()
    if frame is None:
        return str(original or "")
    if frame.get("caption") is None:
        values = card_variables(frame["data"], frame["event"], extras=_runtime_extras(module, frame))
        frame["caption"] = render_card(DEFAULT_CARD_TEMPLATE, values)
    return frame["caption"]


class _WeComCaptionProxy:
    def __init__(self, notifier: Any, caption: str):
        self._notifier, self._caption = notifier, caption

    def _send_wecom_photo(self, photo_bytes: Any, html_text: Any, inline_keyboard: Any = None, touser: str = "@all") -> Any:
        return self._notifier._send_wecom_photo(photo_bytes, self._caption, inline_keyboard, touser)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._notifier, name)


def install_library_notify_card_patch(app: Any = None, module: Any = None, template_module: Any = None) -> bool:
    global _INSTALLED
    if _INSTALLED:
        return True
    if module is None:
        from app.services import bot_service as module
    if template_module is None:
        from app.plugins.notify_template import plugin as template_module
    from . import notification_fix_patch as reliability
    plugin = template_module.NotifyTemplatePlugin
    legacy_templates = {k: template_module.DEFAULT_TEMPLATES[k] for k in KEYS}
    template_module.DEFAULT_TEMPLATES.update({k: DEFAULT_CARD_TEMPLATE for k in KEYS})
    old_runner = reliability._run_library_handler_with_filter

    @wraps(old_runner)
    def runner(handler: Any, data: Any, event_type: str, *args: Any, **kwargs: Any) -> Any:
        existing = _FRAME.get()
        if existing is not None:
            return old_runner(handler, data, event_type, *args, **kwargs)
        token = _FRAME.set({"data": dict(data or {}), "event": event_type, "caption": None})
        try:
            return old_runner(handler, data, event_type, *args, **kwargs)
        finally:
            _FRAME.reset(token)
    reliability._run_library_handler_with_filter = runner
    old_render, old_preview, old_schema = plugin.render, plugin.preview, plugin.get_config_schema

    @wraps(old_render)
    def render(self: Any, template_key: str, variables: Any) -> str:
        if template_key not in KEYS:
            return old_render(self, template_key, variables)
        frame = _FRAME.get()
        data, event = (frame["data"], frame["event"]) if frame else ({}, "episode" if template_key.endswith("episode") else "item")
        values = card_variables(data, event, variables, _runtime_extras(module, frame) if frame else {})
        selected_template = self.get_template(template_key, values)
        result = render_card(selected_template, values)
        if frame is not None:
            frame["caption"] = result
            legacy_values = {**values, **{k: esc(v, 180) for k, v in dict(variables or {}).items()}}
            legacy_values["overview_block"] = legacy_values.get("overview", "")
            previous = getattr(self, "_get_config", lambda: {})().get("_library_card_previous_templates", {})
            legacy_template = (previous.get(template_key) or legacy_templates[template_key]) if selected_template == DEFAULT_CARD_TEMPLATE else selected_template
            frame["wecom_caption"] = render_card(legacy_template, legacy_values)
        return result
    plugin.render = render

    @wraps(old_preview)
    def preview(self: Any, template_key: str, template_text: str = "") -> str:
        if template_key not in KEYS:
            return old_preview(self, template_key, template_text)
        data, event = sample_event(template_key)
        values = card_variables(data, event, extras={"library": "国产剧", "countries": ["CN"], "season_counts": {"1": 40}})
        return render_card(template_text or self.get_template(template_key, values), values)
    plugin.preview = preview

    @wraps(old_schema)
    def schema(self: Any) -> list[dict[str, Any]]:
        fields = [dict(f) for f in old_schema(self)]
        for field in fields:
            if field.get("key") in KEYS:
                field["default"] = DEFAULT_CARD_TEMPLATE
                field["hint"] = str(field.get("hint") or "") + " 紧凑卡片变量：{card_title} {episode_line} {rating_line} {quality_line} {file_line} {tags_line} {overview_block}（可折叠简介）"
        return fields
    plugin.get_config_schema = schema
    cls = module.NotificationBot
    old_photo, old_groups = cls.send_photo, cls._notify_groups

    @wraps(old_photo)
    def send_photo(self: Any, chat_id: Any, photo_io: Any, caption: Any, parse_mode: Any = "HTML", reply_markup: Any = None, platform: Any = "all", wecom_photo_io: Any = None) -> Any:
        frame = _FRAME.get()
        if frame is None:
            return old_photo(self, chat_id, photo_io, caption, parse_mode, reply_markup, platform, wecom_photo_io)
        if platform == "wecom":
            return old_photo(self, chat_id, photo_io, frame.get("wecom_caption", caption), parse_mode, reply_markup, platform, wecom_photo_io)
        new_caption = _caption(module, caption)
        original = frame.get("wecom_caption", str(caption or ""))
        target = _WeComCaptionProxy(self, original) if platform in (None, "all") else self
        return old_photo(target, chat_id, photo_io, new_caption, "HTML", reply_markup, platform, wecom_photo_io)
    cls.send_photo = send_photo

    @wraps(old_groups)
    def groups(self: Any, photo_io: Any, caption: Any) -> Any:
        return old_groups(self, photo_io, _caption(module, caption))
    cls._notify_groups = groups
    old_channel = reliability._send_channel_reliably

    @wraps(old_channel)
    def channel(vendor: Any, chat_id: Any, photo_io: Any, caption: Any, keyboard: Any, **kwargs: Any) -> Any:
        rendered = _caption(module, caption) if kwargs.get("source", "library_notify") == "library_notify" else caption
        return old_channel(vendor, chat_id, photo_io, rendered, keyboard, **kwargs)
    reliability._send_channel_reliably = channel
    _INSTALLED = True
    if app is not None:
        app.state.ep_library_notify_card_patch = VERSION
    log.info("[EP-NOTIFY-CARD] installed version=%s", VERSION)
    return True


def sample_event(key: str = "library_new_episode") -> tuple[dict[str, Any], str]:
    meta = {"Name": "尚公主", "Type": "Series", "ProductionYear": 2026, "CommunityRating": 9.0, "Genres": ["剧情"],
            "Overview": "剧集讲述了天家嫡女与寒门才俊携手共筑清平天下的故事。"}
    item = {"Id": "sample-episode", "Type": "Episode", "IndexNumber": 11, "ParentIndexNumber": 1, "Size": 1352914698,
            "ReleaseGroup": "HHWEB", "MediaStreams": [{"Type": "Video", "Width": 3840, "Height": 2160, "Codec": "hevc"}]}
    if key == "library_new_episode":
        return {"series_info": meta, "episodes": [item], "TransferType": "copy"}, "episode"
    return {**meta, **item, "Name": "示例电影", "Type": "Movie"}, "item"
