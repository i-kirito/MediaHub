"""Expose official HDHive completion notifications through NotifyTemplate."""

from __future__ import annotations

import logging
import re
from typing import Any

logger = logging.getLogger(__name__)
_PREFIX = "[EP-NOTIFY-TRANSFER-TEMPLATE]"
TRANSFER_KEY = "transfer_complete"

DEFAULT_TRANSFER_TEMPLATE = """{media_icon} {media_label}：{subject_with_year}
📦 资源：{resource}
🏷 标签：{tags}
💿 来源：{source_info}
💬 字幕：{subtitle_info}
👤 发布：{uploader}
✅ 资源状态：{resource_state}
📝 Re0 备注：{remark}
🔗 Re0：{re0_url}
☁️ 状态：{status}"""

TRANSFER_SCHEMA_HINT = (
    "图标和字段文案都直接写在模板中，可自由修改或删除；变量只负责填充数据。"
    "可选变量为空时会自动隐藏整行。点击变量卡片可插入到光标位置。"
)

TRANSFER_VARIABLE_GROUPS = [
    {
        "label": "常用",
        "description": "推荐直接使用这些纯数据变量",
        "items": [
            {"key": "media_icon", "label": "媒体图标·动态"},
            {"key": "media_label", "label": "媒体类型"},
            {"key": "subject_with_year", "label": "标题+年份"},
            {"key": "resource", "label": "实际资源文件名"},
            {"key": "tags", "label": "标签"},
            {"key": "source_info", "label": "来源+网盘"},
            {"key": "subtitle_info", "label": "字幕"},
            {"key": "uploader", "label": "发布者"},
            {"key": "resource_state", "label": "资源状态"},
            {"key": "remark", "label": "Re0备注"},
            {"key": "re0_url", "label": "Re0链接"},
            {"key": "status", "label": "最终状态"},
        ],
    },
    {
        "label": "高级数据",
        "description": "需要更细粒度时使用",
        "items": [
            {"key": "subject", "label": "标题"},
            {"key": "year", "label": "年份"},
            {"key": "tmdb_id", "label": "TMDB"},
            {"key": "file_count", "label": "文件数"},
            {"key": "file_ext", "label": "主文件格式"},
            {"key": "file_size", "label": "主文件大小"},
            {"key": "file_info", "label": "文件信息组合"},
            {"key": "share_title", "label": "分享名"},
            {"key": "source", "label": "资源来源"},
            {"key": "drive", "label": "网盘"},
            {"key": "subtitles", "label": "字幕语言"},
            {"key": "subtitle_type", "label": "字幕形式"},
            {"key": "points", "label": "积分"},
            {"key": "unlocked_users", "label": "解锁人数"},
            {"key": "unlock_info", "label": "解锁信息组合"},
            {"key": "validation", "label": "有效状态"},
            {"key": "unlocked", "label": "解锁状态"},
        ],
    },
    {
        "label": "兼容旧模板",
        "description": "旧模板仍可继续使用；这些变量自带图标/字段名",
        "items": [
            {"key": "tmdb_line", "label": "TMDB整行"},
            {"key": "file_line", "label": "文件整行"},
            {"key": "share_line", "label": "分享整行"},
            {"key": "tags_line", "label": "标签整行"},
            {"key": "source_line", "label": "来源整行"},
            {"key": "subtitle_line", "label": "字幕整行"},
            {"key": "uploader_line", "label": "发布者整行"},
            {"key": "unlock_line", "label": "解锁整行"},
            {"key": "resource_state_line", "label": "资源状态整行"},
            {"key": "remark_line", "label": "备注整行"},
            {"key": "re0_line", "label": "Re0整行"},
        ],
    },
]

_INSTALLED = False


def _text(value: Any, limit: int = 400) -> str:
    text = re.sub(r"\s+", " ", str(value or "")).strip()
    if len(text) > limit:
        return text[: max(1, limit - 3)].rstrip() + "..."
    return text


def _with_year(subject: str, year: str) -> str:
    if not year:
        return subject
    if re.search(rf"(?<!\d){re.escape(year)}(?!\d)", subject):
        return subject
    return f"{subject} ({year})"


def _transfer_variables(
    notification_context: dict[str, Any],
    response: dict[str, Any],
    enrichment: dict[str, Any] | None,
) -> dict[str, str]:
    meta = dict(enrichment or {})
    subject = _text(notification_context.get("subject") or "未知条目", 140)
    label = _text(notification_context.get("label") or "条目", 20)
    icon = "🎬" if label == "电影" else ("📺" if label == "剧集" else "🎞")
    year = _text(meta.get("year"), 8)
    tmdb_id = _text(meta.get("tmdb_id"), 30)
    resource = _text(
        meta.get("main_file")
        or notification_context.get("resource_title")
        or meta.get("resource_title")
        or subject,
        240,
    )
    file_count = _text(meta.get("file_count"), 20)
    file_ext = _text(meta.get("main_file_ext"), 20)
    file_size = _text(meta.get("main_file_size"), 40)
    share_title = _text(meta.get("share_title"), 180)
    tags = _text(meta.get("tags"), 140)
    source = _text(meta.get("source"), 100)
    drive = _text(meta.get("drive"), 30)
    subtitles = _text(meta.get("subtitles"), 90)
    subtitle_type = _text(meta.get("subtitle_type"), 50)
    uploader = _text(meta.get("uploader"), 80)
    points = _text(meta.get("points"), 30)
    unlocked_users = _text(meta.get("unlocked_users"), 30)
    validation = _text(meta.get("validation"), 30)
    unlocked = _text(meta.get("unlocked"), 30)
    remark = _text(meta.get("remark"), 260)
    re0_url = _text(meta.get("re0_url"), 260)
    status = _text(
        response.get("message") or "官方影巢已完成解锁并转存",
        140,
    )

    file_bits = []
    if file_count and file_count != "0":
        file_bits.append(f"{file_count} 个文件")
    if file_ext:
        file_bits.append(file_ext)
    if file_size:
        file_bits.append(file_size)

    source_bits = [value for value in (source, drive) if value]
    subtitle_bits = [value for value in (subtitles, subtitle_type) if value]
    unlock_bits = []
    if points:
        unlock_bits.append("免费" if points == "免费" else f"积分 {points}")
    if unlocked_users:
        unlock_bits.append(f"{unlocked_users} 人解锁")
    state_bits = [value for value in (validation, unlocked) if value]

    file_info = " · ".join(file_bits)
    source_info = " · ".join(source_bits)
    subtitle_info = " · ".join(subtitle_bits)
    unlock_info = " · ".join(unlock_bits)
    resource_state = " · ".join(state_bits)

    return {
        "media_icon": icon,
        "media_label": label,
        "subject": subject,
        "subject_with_year": _with_year(subject, year),
        "year": year,
        "tmdb_id": tmdb_id,
        "resource": resource,
        "main_file": resource,
        "file_count": file_count,
        "file_ext": file_ext,
        "file_size": file_size,
        "file_info": file_info,
        "share_title": share_title,
        "tags": tags,
        "source": source,
        "drive": drive,
        "source_info": source_info,
        "subtitles": subtitles,
        "subtitle_type": subtitle_type,
        "subtitle_info": subtitle_info,
        "uploader": uploader,
        "points": points,
        "unlocked_users": unlocked_users,
        "unlock_info": unlock_info,
        "validation": validation,
        "unlocked": unlocked,
        "resource_state": resource_state,
        "remark": remark,
        "re0_url": re0_url,
        "status": status,
        # Compatibility variables for templates saved before v216.
        "tmdb_line": f"🆔 TMDB：{tmdb_id}" if tmdb_id else "",
        "file_line": f"📁 文件：{file_info}" if file_info else "",
        "share_line": f"🗂 分享：{share_title}" if share_title and share_title != resource else "",
        "tags_line": f"🏷 标签：{tags}" if tags else "",
        "source_line": f"💿 来源：{source_info}" if source_info else "",
        "subtitle_line": f"💬 字幕：{subtitle_info}" if subtitle_info else "",
        "uploader_line": f"👤 发布：{uploader}" if uploader else "",
        "unlock_line": f"🎟 解锁：{unlock_info}" if unlock_info else "",
        "resource_state_line": f"✅ 资源状态：{resource_state}" if resource_state else "",
        "remark_line": f"📝 Re0 备注：{remark}" if remark else "",
        "re0_line": f"🔗 Re0：{re0_url}" if re0_url else "",
    }


_TRANSFER_TOKEN_RE = re.compile(r"\{([a-zA-Z0-9_]+)\}")


def _render_transfer_text(template: str, variables: dict[str, Any]) -> str:
    values = dict(variables or {})
    output: list[str] = []

    for raw_line in str(template or "").splitlines():
        keys = _TRANSFER_TOKEN_RE.findall(raw_line)
        known = [key for key in keys if key in values]

        # Icons and field labels remain user-editable plain text. When every
        # recognized variable on a line is empty, hide that whole line so
        # optional data never leaves an empty "🏷 标签：" shell behind.
        if keys and len(known) == len(keys) and known:
            if all(not str(values.get(key) or "").strip() for key in known):
                continue

        rendered = raw_line
        for key, value in values.items():
            rendered = rendered.replace("{" + key + "}", str(value or ""))
        rendered = rendered.rstrip()
        if rendered.strip():
            output.append(rendered)

    return "\n".join(output).strip()


def _preview_variables() -> dict[str, str]:
    return _transfer_variables(
        {
            "label": "电影",
            "subject": "熊出没之过年",
            "resource_title": "熊出没之过年 (2013)",
        },
        {"message": "官方影巢已完成解锁并转存"},
        {
            "year": "2013",
            "tmdb_id": "304941",
            "main_file": "Boonie Bears: Homeward Journey.熊出没之过年.2013.BluRay REMUX.1080p.mkv",
            "file_count": 1,
            "main_file_ext": "MKV",
            "main_file_size": "20.67 GB",
            "share_title": "熊出没之过年 港版原盘 1080p REMUX 国粤英三音轨 内封简繁",
            "tags": "1080P · 20.67 GB · REMUX",
            "source": "蓝光原盘/REMUX",
            "drive": "115",
            "subtitles": "简中 / 繁中",
            "subtitle_type": "内封",
            "uploader": "梦鸡的泪吧🤓",
            "points": "4",
            "unlocked_users": "55",
            "validation": "有效",
            "unlocked": "已解锁",
            "remark": "港版原盘 1080p REMUX 国粤英三音轨 内封简繁-字幕音轨均有备注",
            "re0_url": "https://re0.me/resource/115/6868b41b28cf11f09fb60242ac130002",
        },
    )


def install_notify_transfer_template_patch(app: Any | None = None) -> bool:
    global _INSTALLED
    if _INSTALLED:
        return True

    try:
        from app.plugins.notify_template.plugin import NotifyTemplatePlugin
        from overlay import refiner_official_hdhive_patch as official
    except Exception as exc:
        logger.warning("%s import_failed error=%s", _PREFIX, type(exc).__name__)
        return False

    old_schema = NotifyTemplatePlugin.get_config_schema
    old_get_template = NotifyTemplatePlugin.get_template
    old_render = NotifyTemplatePlugin.render
    old_preview = NotifyTemplatePlugin.preview
    old_detail = official._official_gap_success_detail

    if not getattr(old_schema, "__ep_transfer_template__", False):
        def get_config_schema(self):
            schema = [dict(item) for item in old_schema(self)]
            if not any(item.get("key") == TRANSFER_KEY for item in schema):
                field = {
                    "key": TRANSFER_KEY,
                    "label": "✏️ 自定义·转存完成",
                    "type": "textarea",
                    "default": DEFAULT_TRANSFER_TEMPLATE,
                    "hint": TRANSFER_SCHEMA_HINT,
                    "variable_groups": TRANSFER_VARIABLE_GROUPS,
                    "placeholder": "官方影巢缺失补全/转存完成通知正文",
                }
                insert_at = next(
                    (
                        index
                        for index, item in enumerate(schema)
                        if item.get("key") == "notify_enabled"
                    ),
                    len(schema),
                )
                schema.insert(insert_at, field)
            return schema

        get_config_schema.__ep_transfer_template__ = True
        NotifyTemplatePlugin.get_config_schema = get_config_schema

    if not getattr(old_get_template, "__ep_transfer_template__", False):
        def get_template(self, template_key, variables=None):
            if template_key != TRANSFER_KEY:
                return old_get_template(self, template_key, variables)

            try:
                config = self._get_config()
            except Exception:
                config = {}
            style = str(config.get("style") or "default").strip() or "default"
            if style == "custom":
                custom = str(config.get(TRANSFER_KEY) or "").strip()
                if custom:
                    return custom
            return DEFAULT_TRANSFER_TEMPLATE

        get_template.__ep_transfer_template__ = True
        NotifyTemplatePlugin.get_template = get_template

    if not getattr(old_render, "__ep_transfer_template__", False):
        def render(self, template_key, variables):
            if template_key != TRANSFER_KEY:
                return old_render(self, template_key, variables)
            return _render_transfer_text(
                self.get_template(TRANSFER_KEY, variables),
                dict(variables or {}),
            )

        render.__ep_transfer_template__ = True
        NotifyTemplatePlugin.render = render

    if not getattr(old_preview, "__ep_transfer_template__", False):
        def preview(self, template_key, template_text=""):
            if template_key != TRANSFER_KEY:
                return old_preview(self, template_key, template_text)
            template = (
                str(template_text or "").strip()
                or self.get_template(TRANSFER_KEY)
            )
            body = _render_transfer_text(template, _preview_variables())
            # The official gap notifier keeps this title outside the editable
            # detail template. Include it in preview so the UI mirrors Telegram.
            return "🔔 <b>✅ 官方影巢缺失补全完成</b>\n\n" + body

        preview.__ep_transfer_template__ = True
        NotifyTemplatePlugin.preview = preview

    if not getattr(old_detail, "__ep_transfer_template__", False):
        def official_gap_success_detail(
            notification_context,
            payload_data,
            response,
            enrichment=None,
        ):
            fallback = old_detail(
                notification_context,
                payload_data,
                response,
                enrichment,
            )
            try:
                from app.plugins import get_plugin

                plugin = get_plugin("notify_template")
                if plugin is None:
                    return fallback
                variables = _transfer_variables(
                    dict(notification_context or {}),
                    dict(response or {}),
                    dict(enrichment or {}),
                )
                rendered = plugin.render(TRANSFER_KEY, variables)
                if not rendered:
                    return fallback
                fit = getattr(official, "_fit_notification_detail", None)
                if callable(fit):
                    return fit(rendered.splitlines())
                return rendered
            except Exception as exc:
                logger.warning(
                    "%s render_fallback error=%s",
                    _PREFIX,
                    type(exc).__name__,
                )
                return fallback

        official_gap_success_detail.__ep_transfer_template__ = True
        official._official_gap_success_detail = official_gap_success_detail

    _INSTALLED = True
    if app is not None:
        app.state.ep_notify_transfer_template_patch = "installed"
    logger.info("%s installed", _PREFIX)
    return True


__all__ = [
    "DEFAULT_TRANSFER_TEMPLATE",
    "TRANSFER_KEY",
    "install_notify_transfer_template_patch",
]
