"""Track official HDHive queue jobs for refiner and gaps workflows."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import re
import threading
import time
from importlib import import_module
from typing import Any, Awaitable, Callable

from .refiner_engine.services.official_hdhive import (
    OFFICIAL_PENDING_STATUSES,
    OFFICIAL_TERMINAL_STATUSES,
    get_official_unlock_job,
    normalize_official_job_result,
    official_hdhive_enabled,
)


logger = logging.getLogger(__name__)
_PREFIX = "[EP-HDHIVE-OFFICIAL]"
_PLAN_JOB_RE = re.compile(r"\[official_hdhive_job:(\d+)\]")
_tasks: dict[tuple[str, str], asyncio.Task] = {}
_stopping = False
_VERIFY_INTERVAL = 20.0
_VERIFY_TIMEOUT = 900.0
_TERMINAL_NOTIFICATION_LOCK = threading.Lock()
_TERMINAL_NOTIFICATION_INFLIGHT: set[str] = set()
_TERMINAL_NOTIFICATION_SENT: set[str] = set()
_LEGACY_NOTIFICATION_ATTEMPTS = 3


def _terminal_notification_key(
    kind: str,
    identity: str | int,
    job_id: int,
) -> str:
    """Build a non-secret idempotency key for one official queue job."""

    return f"official_hdhive:{kind}:{str(identity)}:{int(job_id)}"


def _claim_terminal_notification(key: str) -> bool:
    """Claim a terminal notification without holding an async lock."""

    with _TERMINAL_NOTIFICATION_LOCK:
        if key in _TERMINAL_NOTIFICATION_SENT or key in _TERMINAL_NOTIFICATION_INFLIGHT:
            return False
        _TERMINAL_NOTIFICATION_INFLIGHT.add(key)
        return True


def _finish_terminal_notification(key: str, delivered: bool) -> None:
    with _TERMINAL_NOTIFICATION_LOCK:
        _TERMINAL_NOTIFICATION_INFLIGHT.discard(key)
        if delivered:
            _TERMINAL_NOTIFICATION_SENT.add(key)


def _reset_terminal_notification_state() -> None:
    """Test hook; production state is intentionally process-local."""

    with _TERMINAL_NOTIFICATION_LOCK:
        _TERMINAL_NOTIFICATION_INFLIGHT.clear()
        _TERMINAL_NOTIFICATION_SENT.clear()


def _response_resource_title(response: dict | None) -> str:
    data = response.get("data") if isinstance(response, dict) else {}
    if not isinstance(data, dict):
        data = {}
    return str(
        data.get("title")
        or data.get("name")
        or data.get("resource_title")
        or ""
    ).strip()


def _gap_notification_context(
    mark: dict[str, Any],
    payload_data: dict[str, Any],
    response: dict[str, Any],
) -> dict[str, Any]:
    """Build an accurate subject for gap and generic HDHive queue notices.

    Older request/calendar entry points can reuse ``/gaps/download_hdhive``
    with only a resource slug.  Those jobs are not a series gap and therefore
    have no ``series_name`` in their transfer mark.  Prefer the official
    resource title for that path instead of rendering a misleading
    ``未知剧集`` label.
    """

    raw_result = payload_data.get("result")
    if not isinstance(raw_result, dict):
        raw_result = {}

    series_name = str(
        mark.get("series_name") or payload_data.get("series_name") or ""
    ).strip()
    series_id = str(payload_data.get("series_id") or "").strip()
    try:
        season_number = int(
            mark.get("season_number") or payload_data.get("season") or 0
        )
    except (TypeError, ValueError):
        season_number = 0
    episodes = mark.get("episodes") or payload_data.get("episodes") or []
    is_movie_collection = series_id.startswith("movie-collection:")
    has_gap_context = bool(
        series_name
        or (series_id and not is_movie_collection)
        or season_number > 0
        or episodes
    )

    resource_title = str(
        mark.get("resource_title")
        or payload_data.get("media_title")
        or payload_data.get("resource_title")
        or raw_result.get("title")
        or raw_result.get("name")
        or _response_resource_title(response)
        or ""
    ).strip()

    media_type = str(
        payload_data.get("media_type")
        or payload_data.get("type")
        or raw_result.get("media_type")
        or raw_result.get("type")
        or ""
    ).strip().lower()

    if has_gap_context:
        subject = series_name or resource_title or ("未知电影" if media_type == "movie" else "未知剧集")
        return {
            "is_gap": True,
            "label": "电影" if media_type == "movie" or is_movie_collection else "剧集",
            "subject": subject,
            "resource_title": resource_title,
        }

    label = "电影" if media_type == "movie" or is_movie_collection else "条目"
    return {
        "is_gap": False,
        "label": label,
        "subject": resource_title or "未知条目",
        "resource_title": resource_title,
    }


def _resource_meta_text(value: Any, limit: int = 500) -> str:
    text = re.sub(r"\s+", " ", str(value or "")).strip()
    if len(text) > limit:
        return f"{text[: max(1, limit - 3)].rstrip()}..."
    return text


def _resource_meta_values(value: Any) -> list[str]:
    if isinstance(value, (list, tuple, set, frozenset)):
        raw = value
    elif value in (None, ""):
        raw = []
    else:
        raw = [value]
    values: list[str] = []
    seen: set[str] = set()
    for item in raw:
        text = _resource_meta_text(item, 100)
        key = text.casefold()
        if text and key not in seen:
            seen.add(key)
            values.append(text)
    return values


def _meta_dict(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _format_notification_bytes(value: Any) -> str:
    try:
        size = float(value or 0)
    except (TypeError, ValueError):
        return ""
    if not size or size <= 0:
        return ""
    units = ("B", "KB", "MB", "GB", "TB")
    index = 0
    while size >= 1024 and index < len(units) - 1:
        size /= 1024
        index += 1
    precision = 0 if index == 0 else (1 if size >= 100 else 2)
    return f"{size:.{precision}f} {units[index]}"


def _notification_filename(value: Any) -> str:
    text = str(value or "").replace("\\", "/").rstrip("/")
    return _resource_meta_text(text.rsplit("/", 1)[-1], 240) if text else ""


_VIDEO_EXTENSIONS = {
    "mkv", "mp4", "m4v", "avi", "mov", "ts", "m2ts", "wmv", "flv", "webm",
}


def _main_notification_file(files: list[dict[str, Any]]) -> dict[str, Any]:
    candidates = [dict(item) for item in files if isinstance(item, dict)]
    if not candidates:
        return {}
    videos = [
        item for item in candidates
        if str(item.get("extension") or "").strip().lower().lstrip(".") in _VIDEO_EXTENSIONS
    ]
    pool = videos or candidates

    def _rank(item: dict[str, Any]) -> tuple[float, int]:
        try:
            size = float(item.get("size") or 0)
        except (TypeError, ValueError):
            size = 0.0
        return size, len(str(item.get("name") or ""))

    return max(pool, key=_rank)


def _transfer_file_names(response: dict[str, Any]) -> list[str]:
    data = _meta_dict(response.get("data"))
    transfer = _meta_dict(data.get("transfer"))
    values = transfer.get("files")
    if not isinstance(values, list):
        values = []
    return [
        _notification_filename(value)
        for value in values
        if _notification_filename(value)
    ]


def _payload_result_sources(payload_data: dict[str, Any]) -> list[dict[str, Any]]:
    result = _meta_dict(payload_data.get("result"))
    hive = _meta_dict(result.get("hdhive_info"))
    raw = _meta_dict(result.get("_raw"))
    raw_hive = _meta_dict(raw.get("hdhive_info"))
    return [result, hive, raw, raw_hive]


def _source_first(sources: list[dict[str, Any]], *keys: str) -> Any:
    for source in sources:
        for key in keys:
            value = source.get(key)
            if value not in (None, "", [], {}):
                return value
    return None


def _source_values(sources: list[dict[str, Any]], *keys: str) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for source in sources:
        for key in keys:
            for text in _resource_meta_values(source.get(key)):
                folded = text.casefold()
                if folded not in seen:
                    seen.add(folded)
                    out.append(text)
    return out


def _resource_resolution_label_from_sources(sources: list[dict[str, Any]]) -> str:
    values = _source_values(
        sources,
        "video_resolution",
        "resolution",
        "ui_resolution",
    )
    normalized: list[str] = []
    seen: set[str] = set()
    for value in values:
        low = value.casefold().replace(" ", "")
        if low in {"2160p", "uhd", "4k", "4kuhd"}:
            label = "4K"
        elif low == "1080p":
            label = "1080P"
        elif low == "720p":
            label = "720P"
        else:
            label = value
        key = label.casefold()
        if key not in seen:
            seen.add(key)
            normalized.append(label)
    return "/".join(normalized[:3])


def _resource_size_label_from_sources(
    sources: list[dict[str, Any]],
    main_file: dict[str, Any] | None = None,
) -> str:
    if main_file:
        text = _format_notification_bytes(main_file.get("size"))
        if text:
            return text
    for source in sources:
        for key in ("share_size", "size_text", "ui_size"):
            text = _resource_meta_text(source.get(key), 60)
            if text:
                return text
        for key in ("size_bytes", "size"):
            text = _format_notification_bytes(source.get(key))
            if text:
                return text
    return ""


def _resource_encoding_label_from_sources(sources: list[dict[str, Any]]) -> str:
    explicit = " ".join(_source_values(sources, "video_encode", "video_codec", "codec"))
    searchable_parts = [explicit]
    for source in sources:
        searchable_parts.extend(
            [
                _resource_meta_text(source.get("title"), 500),
                _resource_meta_text(source.get("name"), 500),
                _resource_meta_text(source.get("remark"), 500),
                " ".join(_resource_meta_values(source.get("source"))),
            ]
        )
    searchable = " ".join(searchable_parts).casefold()
    if re.search(r"\b(?:bd[ ._-]?)?remux\b", searchable, re.I):
        return "REMUX"
    codec_rules = (
        (r"\b(?:hevc|h[ ._-]?265|x265)\b", "HEVC"),
        (r"\b(?:avc|h[ ._-]?264|x264)\b", "H.264"),
        (r"\bav1\b", "AV1"),
        (r"\bvp9\b", "VP9"),
        (r"\bvc[ ._-]?1\b", "VC-1"),
        (r"\bmpeg[ ._-]?2\b", "MPEG-2"),
    )
    for pattern, label in codec_rules:
        if re.search(pattern, searchable, re.I):
            return label
    return _resource_meta_text(explicit, 40)


def _notification_year(*values: Any) -> str:
    for value in values:
        match = re.search(r"(?<!\d)((?:19|20)\d{2})(?!\d)", str(value or ""))
        if match:
            return match.group(1)
    return ""


def _notification_tmdb_id(payload_data: dict[str, Any], response: dict[str, Any]) -> str:
    coverage = _meta_dict(response.get("_gap_import_coverage"))
    value = payload_data.get("tmdb_id") or coverage.get("tmdb_id")
    text = str(value or "").strip()
    return text if text and text != "0" else ""


def _notification_uploader(sources: list[dict[str, Any]]) -> str:
    for source in sources:
        user = source.get("user")
        if isinstance(user, dict):
            text = _resource_meta_text(
                user.get("nickname") or user.get("name") or user.get("username"),
                80,
            )
            if text:
                return text
        text = _resource_meta_text(
            source.get("uploader") or source.get("user_name"),
            80,
        )
        if text:
            return text
    return ""


def _notification_points(sources: list[dict[str, Any]], job: dict[str, Any]) -> str:
    value = _source_first(sources, "unlock_points", "points_cost", "points")
    if value in (None, ""):
        value = job.get("points_cost")
    try:
        points = float(value)
    except (TypeError, ValueError):
        return ""
    if points <= 0:
        return "免费"
    return str(int(points)) if points.is_integer() else f"{points:g}"


def _notification_validation_label(sources: list[dict[str, Any]]) -> str:
    value = str(_source_first(sources, "validate_status") or "").strip().lower()
    mapping = {
        "valid": "有效",
        "invalid": "失效",
        "unknown": "未知",
    }
    return mapping.get(value, _resource_meta_text(value, 30)) if value else ""


def _notification_unlocked_label(sources: list[dict[str, Any]]) -> str:
    value = _source_first(sources, "is_unlocked")
    if isinstance(value, bool):
        return "已解锁" if value else "未解锁"
    return ""


def _notification_public_quote(slug: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """Read public HDHive metadata/file list without enqueueing or transferring."""

    if not slug:
        return {}, {}
    try:
        from app.plugins import get_plugin

        plugin = get_plugin("hdhive")
        if plugin is None or not callable(getattr(plugin, "is_available", None)):
            return {}, {}
        if not plugin.is_available():
            return {}, {}
        account = plugin.store.get_account(account_id=None, public=False)
        account_id = str(account.get("id") or "") if isinstance(account, dict) else ""
        if not account_id:
            return {}, {}

        quote: dict[str, Any] = {}
        getter = getattr(plugin, "_get_resource_quote_by_slug", None)
        if callable(getter):
            raw_quote = getter(slug, account_id)
            if isinstance(raw_quote, dict):
                allowed = {
                    "title",
                    "remark",
                    "share_size",
                    "video_resolution",
                    "source",
                    "subtitle_language",
                    "subtitle_type",
                    "user",
                    "uploader",
                    "unlock_points",
                    "validate_status",
                    "pan_type",
                    "drive_type",
                    "is_official",
                    "is_unlocked",
                    "unlocked_users_count",
                    "created_at",
                    "updated_at",
                    "slug",
                    "video_encode",
                    "video_codec",
                    "codec",
                }
                quote = {key: raw_quote.get(key) for key in allowed if key in raw_quote}

        file_meta: dict[str, Any] = {}
        request = getattr(plugin, "_request_with_refresh", None)
        if callable(request):
            raw_files = request(
                "GET",
                f"/resources/file-list/{slug}",
                account_id=account_id,
            )
            data = (
                raw_files.get("data")
                if isinstance(raw_files, dict) and isinstance(raw_files.get("data"), dict)
                else {}
            )
            raw_list = data.get("files")
            if not isinstance(raw_list, list):
                raw_list = []
            files = []
            for item in raw_list[:200]:
                if not isinstance(item, dict):
                    continue
                files.append(
                    {
                        "name": _resource_meta_text(item.get("name"), 260),
                        "path": _resource_meta_text(item.get("path"), 500),
                        "size": item.get("size"),
                        "extension": _resource_meta_text(item.get("extension"), 20),
                    }
                )
            file_meta = {
                "share_title": _resource_meta_text(data.get("share_title"), 220),
                "file_count": data.get("file_count"),
                "returned_count": len(files),
                "truncated": bool(data.get("truncated")),
                "provider": _resource_meta_text(data.get("provider"), 30),
                "resource_validate_status": _resource_meta_text(
                    data.get("resource_validate_status"),
                    30,
                ),
                "files": files,
            }
        return quote, file_meta
    except Exception as exc:
        logger.info(
            "%s notification_metadata_lookup_skipped slug=%s error=%s",
            _PREFIX,
            slug[:12],
            type(exc).__name__,
        )
        return {}, {}


async def _official_gap_notification_enrichment(
    *,
    job: dict[str, Any],
    resource_key: str,
    payload_data: dict[str, Any],
    response: dict[str, Any],
) -> dict[str, Any]:
    slug = str(job.get("slug") or resource_key or "").strip()
    quote, file_meta = await asyncio.to_thread(_notification_public_quote, slug)

    response_data = _meta_dict(response.get("data"))
    result_sources = _payload_result_sources(payload_data)
    sources = [quote, *result_sources, response_data]

    files = file_meta.get("files")
    if not isinstance(files, list):
        files = []
    main_file = _main_notification_file(files)
    transfer_names = _transfer_file_names(response)
    main_name = _notification_filename(main_file.get("name"))
    if not main_name and transfer_names:
        main_name = next(
            (
                name
                for name in transfer_names
                if name.rsplit(".", 1)[-1].lower() in _VIDEO_EXTENSIONS
            ),
            transfer_names[0],
        )

    response_title = _resource_meta_text(
        response_data.get("title") or response_data.get("name"),
        180,
    )
    quote_title = _resource_meta_text(quote.get("title"), 180)
    share_title = _resource_meta_text(file_meta.get("share_title"), 180)
    remark = _resource_meta_text(
        _source_first(sources, "remark", "description"),
        260,
    )

    resolutions = _resource_resolution_label_from_sources(sources)
    size_label = _resource_size_label_from_sources(sources, main_file)
    encoding = _resource_encoding_label_from_sources(sources)
    source_values = _source_values(sources, "source")
    subtitles = _source_values(
        sources,
        "subtitle_language",
        "subtitle_lang",
    )
    subtitle_types = _source_values(sources, "subtitle_type")
    uploader = _notification_uploader(sources)
    points = _notification_points(sources, job)
    validation = _notification_validation_label(sources)
    unlocked = _notification_unlocked_label(sources)

    unlocked_users = _source_first(sources, "unlocked_users_count")
    try:
        unlocked_users_text = str(int(unlocked_users)) if unlocked_users is not None else ""
    except (TypeError, ValueError):
        unlocked_users_text = ""

    drive = _resource_meta_text(
        _source_first(sources, "pan_type", "drive_type") or response_data.get("drive_type"),
        30,
    )

    try:
        file_count = int(file_meta.get("file_count") or 0)
    except (TypeError, ValueError):
        file_count = 0
    if file_count <= 0:
        transfer = _meta_dict(response_data.get("transfer"))
        try:
            file_count = int(transfer.get("total") or len(transfer_names) or 0)
        except (TypeError, ValueError):
            file_count = len(transfer_names)

    main_ext = _resource_meta_text(main_file.get("extension"), 20).upper()
    if not main_ext and main_name and "." in main_name:
        main_ext = main_name.rsplit(".", 1)[-1].upper()[:12]

    tags = [resolutions, size_label, encoding]
    year = _notification_year(
        quote_title,
        response_title,
        share_title,
        main_name,
        _source_first(result_sources, "title", "name"),
    )

    coverage = _meta_dict(response.get("_gap_import_coverage"))
    tmdb_id = _notification_tmdb_id(payload_data, response)

    return {
        "slug": slug,
        "re0_url": f"https://re0.me/resource/115/{slug}" if slug else "",
        "tmdb_id": tmdb_id,
        "year": year,
        "resource_title": quote_title or response_title,
        "main_file": main_name,
        "main_file_size": _format_notification_bytes(main_file.get("size")),
        "main_file_ext": main_ext,
        "share_title": share_title,
        "file_count": file_count,
        "tags": " · ".join(value for value in tags if value),
        "source": " / ".join(source_values[:4]),
        "subtitles": " / ".join(subtitles[:6]),
        "subtitle_type": " / ".join(subtitle_types[:4]),
        "uploader": uploader,
        "points": points,
        "validation": validation,
        "unlocked": unlocked,
        "unlocked_users": unlocked_users_text,
        "drive": drive,
        "remark": remark,
        "coverage_source": _resource_meta_text(coverage.get("source"), 50),
    }


def _fit_notification_detail(lines: list[str], limit: int = 1160) -> str:
    clean = [line.strip() for line in lines if str(line or "").strip()]
    text = "\n".join(clean)
    if len(text) <= limit:
        return text
    # Preserve the first identifying lines and terminal status; progressively
    # trim verbose metadata rather than letting the shared sender cut mid-line.
    trimmed: list[str] = []
    remaining = limit
    for line in clean:
        if remaining <= 0:
            break
        if len(line) + (1 if trimmed else 0) <= remaining:
            trimmed.append(line)
            remaining -= len(line) + (1 if trimmed else 0)
            continue
        if remaining >= 24:
            budget = max(20, remaining - (1 if trimmed else 0))
            trimmed.append(_resource_meta_text(line, budget))
        break
    return "\n".join(trimmed)


def _official_gap_success_detail(
    notification_context: dict[str, Any],
    payload_data: dict[str, Any],
    response: dict[str, Any],
    enrichment: dict[str, Any] | None = None,
) -> str:
    meta = dict(enrichment or {})
    subject = _resource_meta_text(
        notification_context.get("subject") or "未知条目",
        140,
    )
    label = str(notification_context.get("label") or "条目").strip()
    icon = "🎬" if label == "电影" else ("📺" if label == "剧集" else "🎞")

    year = _resource_meta_text(meta.get("year"), 8)
    display_subject = subject
    if year and not re.search(rf"(?<!\d){re.escape(year)}(?!\d)", subject):
        display_subject = f"{subject} ({year})"

    fallback_resource = _resource_meta_text(
        notification_context.get("resource_title")
        or meta.get("resource_title")
        or subject,
        220,
    )
    resource_name = _resource_meta_text(
        meta.get("main_file") or fallback_resource,
        240,
    )

    lines = [f"{icon} {label}：{display_subject}"]
    if meta.get("tmdb_id"):
        lines.append(f"🆔 TMDB：{meta['tmdb_id']}")
    lines.append(f"📦 资源：{resource_name or '未知资源'}")

    file_bits = []
    if meta.get("file_count"):
        file_bits.append(f"{meta['file_count']} 个文件")
    if meta.get("main_file_ext"):
        file_bits.append(str(meta["main_file_ext"]))
    if meta.get("main_file_size"):
        file_bits.append(str(meta["main_file_size"]))
    if file_bits:
        lines.append("📁 文件：" + " · ".join(file_bits))

    if meta.get("share_title") and str(meta["share_title"]) != resource_name:
        lines.append(f"🗂 分享：{_resource_meta_text(meta['share_title'], 170)}")
    if meta.get("tags"):
        lines.append(f"🏷 标签：{_resource_meta_text(meta['tags'], 120)}")

    source_bits = [
        _resource_meta_text(meta.get("source"), 100),
        _resource_meta_text(meta.get("drive"), 30),
    ]
    source_bits = [value for value in source_bits if value]
    if source_bits:
        lines.append("💿 来源：" + " · ".join(source_bits))

    subtitle_bits = [
        _resource_meta_text(meta.get("subtitles"), 90),
        _resource_meta_text(meta.get("subtitle_type"), 50),
    ]
    subtitle_bits = [value for value in subtitle_bits if value]
    if subtitle_bits:
        lines.append("💬 字幕：" + " · ".join(subtitle_bits))

    if meta.get("uploader"):
        lines.append(f"👤 发布：{_resource_meta_text(meta['uploader'], 80)}")

    points_bits = []
    if meta.get("points"):
        points_bits.append(f"积分 {meta['points']}" if meta["points"] != "免费" else "免费")
    if meta.get("unlocked_users"):
        points_bits.append(f"{meta['unlocked_users']} 人解锁")
    if points_bits:
        lines.append("🎟 解锁：" + " · ".join(points_bits))

    state_bits = [
        _resource_meta_text(meta.get("validation"), 30),
        _resource_meta_text(meta.get("unlocked"), 30),
    ]
    state_bits = [value for value in state_bits if value]
    if state_bits:
        lines.append("✅ 资源状态：" + " · ".join(state_bits))

    if meta.get("remark"):
        lines.append(f"📝 Re0 备注：{_resource_meta_text(meta['remark'], 260)}")
    if meta.get("re0_url"):
        lines.append(f"🔗 Re0：{meta['re0_url']}")

    lines.append(
        f"☁️ 状态：{_resource_meta_text(response.get('message') or '官方影巢已完成解锁并转存', 140)}"
    )
    return _fit_notification_detail(lines)


def _resolve_admin_transfer_sender() -> Callable[..., Any] | None:
    """Locate the shared admin notifier without importing it at module load.

    The 1.3.74 base image may not contain the helper yet, so the official
    watcher remains importable and can fall back to the legacy refiner
    notifier.  Keeping resolution lazy also makes old test doubles harmless.
    """

    for module_name in (".admin_notification", ".refiner_engine.services.telegram"):
        try:
            module = import_module(module_name, __package__)
        except Exception:
            continue
        for name in (
            "send_admin_notification_async",
            "notify_admin_transfer",
            "send_admin_notification",
        ):
            sender = getattr(module, name, None)
            if callable(sender):
                return sender
    return None


def _sender_kwargs(sender: Callable[..., Any], values: dict[str, Any]) -> dict[str, Any]:
    """Pass only supported keyword arguments to old/new helper signatures."""

    try:
        signature = inspect.signature(sender)
    except (TypeError, ValueError):
        return values
    parameters = signature.parameters
    if any(parameter.kind == inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()):
        return values
    return {
        key: value
        for key, value in values.items()
        if key in parameters
        and parameters[key].kind != inspect.Parameter.POSITIONAL_ONLY
    }


async def _invoke_sender(sender: Callable[..., Any], values: dict[str, Any]) -> Any:
    def _call() -> Any:
        kwargs = _sender_kwargs(sender, values)
        # The canonical helper is keyword-based.  Support a minimal positional
        # shape for early 1.3.74 test doubles and partial backports.
        if not kwargs and values.get("title") is not None:
            try:
                signature = inspect.signature(sender)
                positional = [
                    parameter
                    for parameter in signature.parameters.values()
                    if parameter.kind
                    in (
                        inspect.Parameter.POSITIONAL_ONLY,
                        inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    )
                ]
                aliases = {
                    "title": values["title"],
                    "detail": values.get("detail", ""),
                    "message": values.get("message", ""),
                    "text": values.get("text", ""),
                    "content": values.get("content", ""),
                    "event": values.get("event", "download"),
                    "event_key": values.get("event_key", "download"),
                    "dedupe_key": values.get("dedupe_key", ""),
                    "idempotency_key": values.get("idempotency_key", ""),
                    "source": values.get("source", "official_hdhive"),
                    "success": values.get("success", False),
                }
                required_count = sum(
                    parameter.default is inspect.Parameter.empty
                    for parameter in positional
                )
                args: list[Any] = []
                for parameter in positional:
                    if parameter.name in aliases:
                        args.append(aliases[parameter.name])
                    elif parameter.default is inspect.Parameter.empty:
                        break
                if args and len(args) == required_count:
                    return sender(*args)
                return sender(values["title"], values.get("detail", ""))
            except TypeError:
                return sender(**values)
        return sender(**kwargs)

    if inspect.iscoroutinefunction(sender):
        value = _call()
    else:
        value = await asyncio.to_thread(_call)
    if inspect.isawaitable(value):
        return await value
    return value


async def _notify_official_terminal(
    *,
    kind: str,
    identity: str | int,
    job_id: int,
    success: bool,
    title: str,
    detail: str,
    legacy_notify: Callable[[], Any] | None = None,
) -> bool:
    """Send one official queue terminal notification safely and idempotently.

    The shared admin helper owns Telegram configuration, retries, multi-chat
    delivery, and the delivery ledger.  This layer only supplies stable
    context and prevents duplicate watcher sends.  If the helper is absent,
    the supplied legacy callback preserves compatibility with older images.
    """

    key = _terminal_notification_key(kind, identity, job_id)
    if not _claim_terminal_notification(key):
        logger.info(
            "%s terminal_notification_suppressed kind=%s id=%s job=%s",
            _PREFIX,
            kind,
            identity,
            job_id,
        )
        return True

    values = {
        "title": title,
        "detail": detail,
        "message": f"{title}\n{detail}".strip(),
        "text": f"{title}\n{detail}".strip(),
        "content": f"{title}\n{detail}".strip(),
        "event": "download",
        "event_key": "download",
        "dedupe_key": key,
        "idempotency_key": key,
        "source": "official_hdhive",
        "success": bool(success),
        "preserve_lines": True,
    }
    delivered = False
    try:
        sender = _resolve_admin_transfer_sender()
        if sender is not None:
            try:
                result = await _invoke_sender(sender, values)
                # The shared helper returns bool.  Treat a legacy None return
                # as success because it historically meant the send path
                # completed without raising.
                delivered = result is not False
            except Exception as exc:
                logger.warning(
                    "%s terminal_notification_error kind=%s id=%s job=%s "
                    "error=%s",
                    _PREFIX,
                    kind,
                    identity,
                    job_id,
                    type(exc).__name__,
                )
        elif legacy_notify is not None:
            for attempt in range(1, _LEGACY_NOTIFICATION_ATTEMPTS + 1):
                try:
                    result = legacy_notify()
                    if inspect.isawaitable(result):
                        result = await result
                    delivered = result is not False
                    if delivered:
                        break
                except Exception as exc:
                    logger.warning(
                        "%s terminal_notification_legacy_error kind=%s id=%s job=%s "
                        "attempt=%d error=%s",
                        _PREFIX,
                        kind,
                        identity,
                        job_id,
                        attempt,
                        type(exc).__name__,
                    )
                if attempt < _LEGACY_NOTIFICATION_ATTEMPTS:
                    await asyncio.sleep(min(1.0, attempt * 0.25))
        else:
            logger.warning(
                "%s terminal_notification_unavailable kind=%s id=%s job=%s",
                _PREFIX,
                kind,
                identity,
                job_id,
            )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning(
            "%s terminal_notification_failed kind=%s id=%s job=%s error=%s",
            _PREFIX,
            kind,
            identity,
            job_id,
            type(exc).__name__,
        )
    finally:
        _finish_terminal_notification(key, delivered)

    if delivered:
        logger.info(
            "%s terminal_notification_sent kind=%s id=%s job=%s success=%s",
            _PREFIX,
            kind,
            identity,
            job_id,
            bool(success),
        )
    else:
        logger.warning(
            "%s terminal_notification_not_delivered kind=%s id=%s job=%s",
            _PREFIX,
            kind,
            identity,
            job_id,
        )
    return delivered


def _task_key(kind: str, identity: str | int) -> tuple[str, str]:
    return kind, str(identity)


def _spawn(kind: str, identity: str | int, coro) -> None:
    if _stopping:
        close = getattr(coro, "close", None)
        if callable(close):
            close()
        return
    key = _task_key(kind, identity)
    existing = _tasks.get(key)
    if existing and not existing.done():
        close = getattr(coro, "close", None)
        if callable(close):
            close()
        return
    task = asyncio.create_task(coro)
    _tasks[key] = task

    def _done(done: asyncio.Task) -> None:
        if _tasks.get(key) is done:
            _tasks.pop(key, None)
        if not done.cancelled() and done.exception():
            logger.error("%s watcher failed kind=%s id=%s: %s", _PREFIX, kind, identity, done.exception())

    task.add_done_callback(_done)


async def _wait_terminal(
    job_id: int,
    on_pending: Callable[[str, dict], Awaitable[None]] | None = None,
) -> dict:
    missing_count = 0
    last_status = ""
    while not _stopping:
        try:
            job = await get_official_unlock_job(job_id)
        except Exception as exc:
            logger.warning("%s query failed job=%s: %s", _PREFIX, job_id, exc)
            await asyncio.sleep(5)
            continue
        if not job:
            missing_count += 1
            if missing_count >= 5:
                return {
                    "id": job_id,
                    "status": "failed",
                    "error_message": "官方影巢任务不存在或已被清理",
                }
        else:
            missing_count = 0
            status = str(job.get("status") or "").strip().lower()
            if status in OFFICIAL_TERMINAL_STATUSES:
                return job
            if status in OFFICIAL_PENDING_STATUSES and status != last_status:
                last_status = status
                if on_pending is not None:
                    await on_pending(status, job)
            elif status not in OFFICIAL_PENDING_STATUSES:
                logger.warning(
                    "%s unknown queue status job=%s status=%s",
                    _PREFIX,
                    job_id,
                    status or "empty",
                )
        await asyncio.sleep(5)
    raise asyncio.CancelledError


def _plan_resource_quote(plan: dict) -> dict:
    try:
        results = json.loads(plan.get("search_results_json") or "[]")
    except (TypeError, json.JSONDecodeError):
        results = []
    try:
        selected_index = int(plan.get("selected_index") or -1)
    except (TypeError, ValueError):
        selected_index = -1
    if (
        isinstance(results, list)
        and 0 <= selected_index < len(results)
        and isinstance(results[selected_index], dict)
    ):
        return dict(results[selected_index])
    try:
        current = json.loads(plan.get("current_quality_json") or "{}")
    except (TypeError, json.JSONDecodeError):
        current = {}
    return current if isinstance(current, dict) else {}


async def _verify_plan_transfer_visible(plan: dict, response: dict) -> dict:
    from .hdhive_transfer_folders import resolve_hdhive_category_folder
    from .refiner_engine.services.transfer_verify import (
        verify_hdhive_transfer_visible,
    )

    quote = _plan_resource_quote(plan)
    data = response.get("data") if isinstance(response.get("data"), dict) else {}
    response["data"] = dict(data)
    folder_info = await resolve_hdhive_category_folder(
        quote.get("media_type") or quote.get("type"),
        explicit_folder_id=str(response["data"].get("_target_folder") or ""),
    )
    response["data"]["_target_folder"] = str(folder_info["folder_id"])
    if folder_info.get("path"):
        response["data"]["_target_folder_path"] = folder_info["path"]
    started = time.monotonic()
    last_verify = {
        "ok": False,
        "pending": True,
        "message": "等待 115 资源可见",
    }
    while not _stopping:
        last_verify = await verify_hdhive_transfer_visible(
            quote,
            response,
            attempts=1,
            delay_seconds=0,
            account_search_after=0.0,
        )
        if last_verify.get("ok") or not last_verify.get("pending"):
            return last_verify
        if time.monotonic() - started >= _VERIFY_TIMEOUT:
            return {
                **last_verify,
                "pending": False,
                "message": (
                    "官方影巢任务已完成，但 15 分钟内未确认 115 资源入库: "
                    f"{last_verify.get('message') or '未知原因'}"
                ),
            }
        await asyncio.sleep(_VERIFY_INTERVAL)
    raise asyncio.CancelledError


async def _watch_plan(plan_id: str, job_id: int) -> None:
    from .refiner_engine.database import (
        add_subscribe_log,
        get_upgrade_plan,
        update_upgrade_plan_status,
    )
    from .refiner_engine.routers import download

    async def _record_pending(status: str, _job: dict) -> None:
        plan = await get_upgrade_plan(plan_id)
        if not plan or str(plan.get("status") or "") != "transferring":
            return
        await update_upgrade_plan_status(
            plan_id,
            "transferring",
            f"[official_hdhive_job:{job_id}] 官方影巢任务 {status}",
        )

    job = await _wait_terminal(job_id, _record_pending)
    result = normalize_official_job_result(job)
    plan = await get_upgrade_plan(plan_id)
    if not plan or str(plan.get("status") or "") != "transferring":
        return
    item_name = download._plan_item_name(plan)
    item_id = download._plan_item_id(plan)
    if result["status"] == "transferred":
        await update_upgrade_plan_status(
            plan_id,
            "transferring",
            f"[official_hdhive_job:{job_id}] 官方影巢已完成，正在确认 115 入库",
        )
        verify = await _verify_plan_transfer_visible(plan, result)
        if not verify.get("ok"):
            message = verify.get("message") or "官方影巢已完成，但 115 未确认资源入库"
            await update_upgrade_plan_status(plan_id, "failed", message)
            await add_subscribe_log(
                "",
                "手动洗版",
                "error",
                item_name,
                item_id,
                f"官方影巢 115 入库确认失败: {message}",
            )
            await _notify_official_terminal(
                kind="plan",
                identity=plan_id,
                job_id=job_id,
                success=False,
                title="❌ 官方影巢入库确认失败",
                detail=f"条目: {item_name}\n原因: {message}",
                legacy_notify=lambda: download._notify_download_result(
                    "❌ 官方影巢入库确认失败",
                    f"条目: {item_name}\n原因: {message}",
                ),
            )
            return
        message = result.get("message") or "官方影巢已完成解锁并转存"
        await update_upgrade_plan_status(plan_id, "done", message)
        await add_subscribe_log(
            "",
            "手动洗版",
            "transfer",
            item_name,
            item_id,
            f"官方影巢转存完成: {message}",
        )
        await _notify_official_terminal(
            kind="plan",
            identity=plan_id,
            job_id=job_id,
            success=True,
            title="✅ 官方影巢转存完成",
            detail=f"条目: {item_name}\n{message}",
            legacy_notify=lambda: download._notify_download_result(
                "✅ 官方影巢转存完成",
                f"条目: {item_name}\n{message}",
            ),
        )
        return
    message = result.get("message") or "官方影巢任务执行失败"
    await update_upgrade_plan_status(plan_id, "failed", message)
    await add_subscribe_log(
        "",
        "手动洗版",
        "error",
        item_name,
        item_id,
        f"官方影巢转存失败: {message}",
    )
    await _notify_official_terminal(
        kind="plan",
        identity=plan_id,
        job_id=job_id,
        success=False,
        title="❌ 官方影巢转存失败",
        detail=f"条目: {item_name}\n原因: {message}",
        legacy_notify=lambda: download._notify_download_result(
            "❌ 官方影巢转存失败",
            f"条目: {item_name}\n原因: {message}",
        ),
    )


def schedule_plan_unlock_job(plan_id: str, job_id: int) -> None:
    if plan_id and job_id > 0:
        _spawn("plan", plan_id, _watch_plan(plan_id, job_id))


async def _watch_review(review_id: int, job_id: int) -> None:
    from .refiner_engine.database import (
        add_subscribe_log,
        get_subscribe_review,
        update_subscribe_review_result,
    )
    from .refiner_engine.routers import subscribe

    async def _record_pending(status: str, _job: dict) -> None:
        current = await get_subscribe_review(review_id)
        if not current or current.get("status") != "processing":
            return
        await update_subscribe_review_result(
            review_id,
            "processing",
            f"官方影巢任务 #{job_id} {status}，等待解锁并转存",
            {
                "_transfer_stage": "waiting_hdhive",
                "_official_hdhive_job_id": job_id,
                "_official_hdhive_job_status": status,
            },
        )

    job = await _wait_terminal(job_id, _record_pending)
    response = normalize_official_job_result(job)
    review = await get_subscribe_review(review_id)
    if not review or review.get("status") != "processing":
        return
    if response["status"] != "transferred":
        message = response.get("message") or "官方影巢任务执行失败"
        await update_subscribe_review_result(
            review_id,
            "failed",
            message,
            {
                "_official_hdhive_job_id": job_id,
                "_official_hdhive_job_status": "failed",
            },
        )
        await subscribe._add_review_activity(review, "error", f"官方影巢转存失败: {message}")
        await _notify_official_terminal(
            kind="review",
            identity=review_id,
            job_id=job_id,
            success=False,
            title=f"❌ 官方影巢转存失败: {review.get('item_name', '') or '未知条目'}",
            detail=message,
        )
        return

    stored = review.get("search_result") if isinstance(review.get("search_result"), dict) else {}
    data = response.get("data") if isinstance(response.get("data"), dict) else {}
    response["data"] = dict(data)
    if not str(response["data"].get("_target_folder") or "").strip():
        explicit_folder = str(stored.get("_transfer_target_folder") or "").strip()
        current_quality = (
            review.get("current_quality")
            if isinstance(review.get("current_quality"), dict)
            else {}
        )
        from .hdhive_transfer_folders import resolve_hdhive_category_folder

        folder_info = await resolve_hdhive_category_folder(
            stored.get("media_type")
            or stored.get("type")
            or current_quality.get("media_type")
            or current_quality.get("type"),
            explicit_folder_id=explicit_folder,
        )
        folder_id = str(folder_info.get("folder_id") or "").strip()
        if not folder_id:
            raise RuntimeError("未解析到 115 转存目录")
        response["data"]["_target_folder"] = folder_id
        if folder_info.get("path"):
            response["data"]["_target_folder_path"] = folder_info["path"]
    verify = await subscribe._verify_hdhive_transfer_visible(
        stored,
        response,
        account_search_after=0.0,
    )
    response["cloud115_verify"] = verify
    if verify.get("ok"):
        message = "转存成功（官方影巢队列与 115 均已确认）"
        await update_subscribe_review_result(
            review_id,
            "approved",
            message,
            {
                "_official_hdhive_job_id": job_id,
                "_official_hdhive_job_status": "success",
                "_transfer_stage": "verified",
                "_transfer_verified_at": time.time(),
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
        await _notify_official_terminal(
            kind="review",
            identity=review_id,
            job_id=job_id,
            success=True,
            title=f"✅ 官方影巢转存完成: {review.get('item_name', '') or '未知条目'}",
            detail=message,
        )
        return
    if verify.get("pending"):
        await update_subscribe_review_result(
            review_id,
            "processing",
            "官方影巢已完成，等待 115 资源落地入库",
            {
                "_official_hdhive_job_id": job_id,
                "_official_hdhive_job_status": "success",
            },
        )
        review = await get_subscribe_review(review_id) or review
        await subscribe._mark_transfer_processing(review, response, "transferred")
        return
    message = verify.get("message") or "官方影巢已完成，但 115 目标目录未确认资源"
    await update_subscribe_review_result(
        review_id,
        "failed",
        message,
        {
            "_official_hdhive_job_id": job_id,
            "_official_hdhive_job_status": "success",
        },
    )
    await subscribe._add_review_activity(review, "error", message)
    await _notify_official_terminal(
        kind="review",
        identity=review_id,
        job_id=job_id,
        success=False,
        title=f"❌ 官方影巢转存失败: {review.get('item_name', '') or '未知条目'}",
        detail=message,
    )


def schedule_review_unlock_job(review_id: int, job_id: int) -> None:
    if review_id > 0 and job_id > 0:
        _spawn("review", review_id, _watch_review(review_id, job_id))


async def _watch_gap(resource_key: str, job_id: int) -> None:
    from .refiner_engine.database import (
        add_subscribe_log,
        list_gap_transfer_marks,
        save_gap_transfer_mark,
    )
    from .refiner_engine.routers import gaps

    job = await _wait_terminal(job_id)
    response = normalize_official_job_result(job)
    marks = await list_gap_transfer_marks([resource_key])
    mark = marks.get(resource_key)
    if not isinstance(mark, dict):
        return
    stored_response = mark.get("response")
    if not isinstance(stored_response, dict):
        stored_response = {}
    context = stored_response.get("_official_context")
    if not isinstance(context, dict):
        context = {}
    payload_data = context.get("payload")
    if not isinstance(payload_data, dict):
        payload_data = {}
    # Completion must retain resource coverage; the clicked season is only
    # the entry point, not the contents of a multi-season transfer.
    from .gap_import_coverage import KEY, coverage_for_mark
    response[KEY] = coverage_for_mark(mark)
    try:
        payload = gaps.GapDownloadPayload(**payload_data)
    except Exception:
        payload = None

    notification_context = _gap_notification_context(mark, payload_data, response)

    status = response["status"]
    if status == "transferred":
        clouddrive = await gaps._refresh_clouddrive_after_gap_transfer(status)
        response["clouddrive"] = clouddrive
        await save_gap_transfer_mark(
            resource_key=resource_key,
            resource_title=mark.get("resource_title", ""),
            series_name=mark.get("series_name", ""),
            season_number=mark.get("season_number", 0),
            episodes=mark.get("episodes") or [],
            status=status,
            response=response,
        )
        await add_subscribe_log(
            "",
            "缺失管理",
            "transfer",
            mark.get("series_name", ""),
            str(payload_data.get("series_id") or ""),
            f"官方影巢缺失补全完成: {response.get('message') or '转存成功'}",
        )
        subject = notification_context["subject"]
        enrichment = await _official_gap_notification_enrichment(
            job=job,
            resource_key=resource_key,
            payload_data=payload_data,
            response=response,
        )
        detail = _official_gap_success_detail(
            notification_context,
            payload_data,
            response,
            enrichment,
        )
        legacy_notify = None
        if payload is not None and notification_context["is_gap"]:
            legacy_notify = lambda: gaps._notify_gap_hdhive_transfer(
                payload,
                response,
                True,
                response.get("message", ""),
            )
        await _notify_official_terminal(
            kind="gap",
            identity=resource_key,
            job_id=job_id,
            success=True,
            title=(
                "✅ 官方影巢缺失补全完成"
                if notification_context["is_gap"]
                else "✅ 官方影巢转存完成"
            ),
            detail=detail,
            legacy_notify=legacy_notify,
        )
        return

    message = response.get("message") or "官方影巢任务执行失败"
    await save_gap_transfer_mark(
        resource_key=resource_key,
        resource_title=mark.get("resource_title", ""),
        series_name=mark.get("series_name", ""),
        season_number=mark.get("season_number", 0),
        episodes=mark.get("episodes") or [],
        status="failed",
        response=response,
    )
    await add_subscribe_log(
        "",
        "缺失管理",
        "error",
        mark.get("series_name", ""),
        str(payload_data.get("series_id") or ""),
        f"官方影巢缺失补全失败: {message}",
    )
    subject = notification_context["subject"]
    resource_title = notification_context["resource_title"]
    detail = (
        f"{notification_context['label']}: {subject}\n"
        f"资源: {resource_title or '未知资源'}\n"
        f"原因: {message}"
    )
    legacy_notify = None
    if payload is not None and notification_context["is_gap"]:
        legacy_notify = lambda: gaps._notify_gap_hdhive_transfer(
            payload,
            response,
            False,
            message,
        )
    await _notify_official_terminal(
        kind="gap",
        identity=resource_key,
        job_id=job_id,
        success=False,
        title=(
            f"❌ 官方影巢缺失补全失败: {subject}"
            if notification_context["is_gap"]
            else f"❌ 官方影巢转存失败: {subject}"
        ),
        detail=detail,
        legacy_notify=legacy_notify,
    )


def schedule_gap_unlock_job(resource_key: str, job_id: int) -> None:
    if resource_key and job_id > 0:
        _spawn("gap", resource_key, _watch_gap(resource_key, job_id))


async def _resume_jobs() -> None:
    global _stopping
    _stopping = False
    if not official_hdhive_enabled():
        return
    from .refiner_engine.database import (
        list_recent_gap_transfer_marks,
        list_subscribe_reviews,
        list_upgrade_plans,
    )

    for plan in await list_upgrade_plans("transferring"):
        match = _PLAN_JOB_RE.search(str(plan.get("progress") or ""))
        if match:
            schedule_plan_unlock_job(str(plan.get("id") or ""), int(match.group(1)))

    for review in await list_subscribe_reviews("processing"):
        result = review.get("search_result")
        if not isinstance(result, dict):
            continue
        if result.get("_transfer_stage") != "waiting_hdhive":
            continue
        try:
            job_id = int(result.get("_official_hdhive_job_id") or 0)
        except (TypeError, ValueError):
            job_id = 0
        schedule_review_unlock_job(int(review.get("id") or 0), job_id)

    for mark in await list_recent_gap_transfer_marks(limit=500):
        if str(mark.get("status") or "").strip().lower() not in OFFICIAL_PENDING_STATUSES:
            continue
        response = mark.get("response")
        if not isinstance(response, dict):
            continue
        try:
            job_id = int(response.get("_official_hdhive_job_id") or 0)
        except (TypeError, ValueError):
            job_id = 0
        schedule_gap_unlock_job(str(mark.get("resource_key") or ""), job_id)

    logger.info("%s resumed %d queue watcher(s)", _PREFIX, len(_tasks))


async def _stop_jobs() -> None:
    global _stopping
    _stopping = True
    tasks = list(_tasks.values())
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    _tasks.clear()


def install_refiner_official_hdhive_patch(app: Any | None = None) -> bool:
    if not official_hdhive_enabled():
        return False
    if app is None:
        return False
    if getattr(app.state, "ep_refiner_official_hdhive", False):
        return True
    app.add_event_handler("startup", _resume_jobs)
    app.add_event_handler("shutdown", _stop_jobs)
    app.state.ep_refiner_official_hdhive = True
    logger.info("%s installed", _PREFIX)
    return True


__all__ = [
    "install_refiner_official_hdhive_patch",
    "schedule_gap_unlock_job",
    "schedule_plan_unlock_job",
    "schedule_review_unlock_job",
]
