"""Compact Telegram cards for the bytecode-only transfer plugins.

HDHive emits two progress messages before Cloud115 emits its result. The
vendor implementations are intentionally left untouched: this module wraps
only their notification helpers, so transfer execution and request status
synchronisation keep their existing behaviour.
"""

from __future__ import annotations

import functools
import html
import logging
import re
import threading
from collections.abc import Mapping
from contextvars import ContextVar
from typing import Any


logger = logging.getLogger(__name__)
_PREFIX = "[EP-TRANSFER-NOTIFY]"
_INSTALLED = False
_INSTALL_LOCK = threading.Lock()
_MAX_TITLE_LENGTH = 180
_MAX_DETAIL_LENGTH = 400
_MAX_FILE_ROWS = 8
# Strip only markup the vendor itself produces.  Unknown `<...>` text may be
# part of a title or backend error and must be retained then escaped for TG.
_VENDOR_TAG_RE = re.compile(
    r"</?(?:a|b|code|del|em|i|pre|s|strong|u)(?:\s[^>]*)?>",
    re.IGNORECASE,
)
_SPACE_RE = re.compile(r"\s+")
_TRANSFER_CONTEXT: ContextVar[Any] = ContextVar("ep_cloud115_notice", default=None)


def _safe_text(value: Any, limit: int = _MAX_DETAIL_LENGTH) -> str:
    """Strip vendor markup and bound user/resource supplied text."""

    text = html.unescape(_VENDOR_TAG_RE.sub("", str(value or "")))
    text = _SPACE_RE.sub(" ", text).strip()
    if len(text) > limit:
        text = f"{text[: max(1, limit - 3)].rstrip()}..."
    return text


def _escaped(value: Any, limit: int = _MAX_DETAIL_LENGTH) -> str:
    return html.escape(_safe_text(value, limit), quote=False)


def _notification_args(
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
) -> tuple[Any, Any, Any]:
    """Read the common `(chat_id, text, platform, ...)` vendor shape."""

    chat_id = kwargs.get("chat_id")
    text = kwargs.get("text")
    platform = kwargs.get("platform")
    if chat_id is None and args:
        chat_id = args[0]
    if text is None and len(args) >= 2:
        text = args[1]
    if platform is None and len(args) >= 3:
        platform = args[2]
    return chat_id, text, platform


def _with_text(
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    text: str,
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    call_args = list(args)
    call_kwargs = dict(kwargs)
    if "text" in call_kwargs:
        call_kwargs["text"] = text
    elif len(call_args) >= 2:
        call_args[1] = text
    else:
        call_kwargs["text"] = text
    return tuple(call_args), call_kwargs


def _title_from_start_message(text: Any) -> str:
    parts = re.split(r"\n\s*\n", str(text or ""), maxsplit=1)
    if len(parts) != 2:
        return ""
    title = _safe_text(parts[1], _MAX_TITLE_LENGTH)
    return re.sub(r"^(?:📦|🎬|📺)\s*", "", title).strip()


def _started_card(title: str) -> str:
    lines = ["⏳ <b>影巢转存已开始</b>"]
    if title:
        lines.extend(("", f"🎬 <b>{_escaped(title, _MAX_TITLE_LENGTH)}</b>"))
    lines.extend(("", "🔓 正在解锁资源", "📤 解锁后将自动存入 115"))
    return "\n".join(lines)


def _result_card(
    *,
    heading: str,
    success: bool,
    title: str = "",
    target: str = "",
    files: list[str] | None = None,
    file_total: int | None = None,
    detail: str = "",
) -> str:
    icon = "✅" if success else "❌"
    lines = [f"{icon} <b>{heading}</b>"]
    if title:
        lines.extend(("", f"🎬 <b>{_escaped(title, _MAX_TITLE_LENGTH)}</b>"))
    if success and target:
        lines.append(f"📁 已存入：<code>{_escaped(target, _MAX_TITLE_LENGTH)}</code>")

    clean_files = [
        _safe_text(item, _MAX_TITLE_LENGTH)
        for item in (files or [])
        if _safe_text(item, _MAX_TITLE_LENGTH)
    ]
    if success and clean_files:
        total = max(len(clean_files), int(file_total or 0))
        lines.append(f"📄 文件（{total}）")
        for name in clean_files[:_MAX_FILE_ROWS]:
            lines.append(f"• <code>{_escaped(name, _MAX_TITLE_LENGTH)}</code>")
        remaining = total - min(len(clean_files), _MAX_FILE_ROWS)
        if remaining:
            lines.append(f"• 另有 {remaining} 个文件")
    if detail:
        lines.append(
            f"⚠️ {'原因' if not success else '说明'}："
            f"<code>{_escaped(detail, _MAX_DETAIL_LENGTH)}</code>"
        )
    return "\n".join(lines)


def _cloud115_success_parts(text: Any) -> tuple[str, list[str], int | None]:
    target = ""
    files: list[str] = []
    total: int | None = None
    for raw_line in str(text or "").splitlines():
        line = _safe_text(raw_line, _MAX_TITLE_LENGTH)
        if not line:
            continue
        target_match = re.search(r"(?:目标|已存入)\s*[:：]\s*(.+)$", line)
        if target_match:
            target = _safe_text(target_match.group(1), _MAX_TITLE_LENGTH)
            continue
        total_match = re.search(r"共\s*(\d+)\s*个文件", line)
        if total_match:
            total = int(total_match.group(1))
        if line.lstrip().startswith(("📄", "📃", "•")):
            name = line.lstrip(" 📄📃•").strip()
            if name and not re.search(r"共\s*\d+\s*个文件", name):
                files.append(name)
    return target, files, total


def _cloud115_transfer_names(text: Any) -> list[str]:
    """Extract resource names from every known Cloud115 success-card layout.

    The bytecode-only plugin writes the system notification before sending
    its Telegram card.  The card nevertheless contains the file names, so we
    capture them while the transfer call is in flight and use them when the
    deferred system log is emitted.  Some deployed plugin revisions put the
    first file on the target line or label it as 资源：; accept those forms
    as well.
    """

    raw = str(text or "")
    if "[115转存] 转存成功" not in raw:
        return []
    clean = html.unescape(_VENDOR_TAG_RE.sub("", raw))
    names: list[str] = []
    after_target = False

    def add_name(value: Any) -> None:
        candidate = _safe_text(value, _MAX_TITLE_LENGTH)
        if not candidate:
            return
        if re.fullmatch(r"(?:\.\.\.\s*)?共\s*\d+\s*个文件", candidate):
            return
        if re.fullmatch(r"另有\s*\d+\s*个文件", candidate):
            return
        if candidate not in names:
            names.append(candidate)

    for raw_line in clean.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        target_match = re.match(
            r"^📁\s*(?:目标|已存入)\s*[:：]\s*(.*)$",
            line,
        )
        if target_match:
            after_target = True
            inline = target_match.group(1).strip()
            # A few plugin revisions put a file marker and name on the same
            # line as the target.  Ordinary folder names are ignored.
            inline_file = re.match(r"^(?:📄|📃|•)\s*(.+)$", inline)
            if inline_file:
                add_name(inline_file.group(1))
            continue

        labelled = re.match(r"^(?:文件|资源|名称)\s*[:：]\s*(.+)$", line)
        if labelled:
            add_name(labelled.group(1))
            continue

        file_marker = re.match(r"^(?:📄|📃|•)\s*(.+)$", line)
        if file_marker and (after_target or not names):
            add_name(file_marker.group(1))
            continue

        if not after_target:
            continue
        # The vendor's older card omitted the file emoji and used plain lines
        # after the target.  Ignore status and folder lines in that layout.
        if line.startswith(("📁", "✅", "❌", "⚠️")):
            continue
        add_name(line)

    return names


def _enrich_cloud115_log(message: Any, names: list[str]) -> str:
    """Add a concrete resource name to the system inbox message."""

    rendered = str(message or "")
    if not names or not re.search(r"转存成功\s*→", rendered):
        return rendered
    name = _safe_text(names[0], _MAX_TITLE_LENGTH)
    if not name or rendered.startswith(f"转存成功 → {name} →"):
        return rendered
    if len(names) > 1:
        # The vendor card includes only the first three names; the original
        # success message retains the authoritative total file count.
        name = "、".join(_safe_text(item, _MAX_TITLE_LENGTH) for item in names[:3])
    return re.sub(
        r"转存成功\s*→",
        lambda _: f"转存成功 → {name} →",
        rendered,
        count=1,
    )


def _failure_detail(text: Any) -> str:
    detail = _safe_text(text, _MAX_DETAIL_LENGTH)
    detail = re.sub(
        r"^(?:❌|⚠️)?\s*\[(?:影巢|115转存)\]\s*"
        r"(?:解锁)?(?:转存)?(?:失败|异常)?[：: ]*",
        "",
        detail,
    ).strip()
    return detail or "未知错误"


def _format_hdhive(text: Any) -> str | None:
    message = str(text or "")
    if "正在解锁并转存" in message:
        return _started_card(_title_from_start_message(message))

    # The first card already says that the unlocked link will be submitted to
    # 115. Cloud115's final card (including failures) remains visible.
    if "解锁成功" in message and "自动转存到 115" in message:
        return None

    if "解锁失败" in message:
        return _result_card(
            heading="影巢转存失败",
            success=False,
            detail=_failure_detail(message),
        )
    if "解锁成功但未获取到链接" in message:
        return _result_card(
            heading="影巢转存失败",
            success=False,
            detail="已解锁，但没有拿到可转存的 115 链接",
        )
    return message


def _format_cloud115(text: Any) -> str:
    message = str(text or "")
    if "[115转存] 转存成功" in message:
        target, files, total = _cloud115_success_parts(message)
        if not files:
            files = _cloud115_transfer_names(message)
        return _result_card(
            heading="115 转存完成",
            success=True,
            target=target,
            files=files,
            file_total=total,
        )

    if "[115转存]" in message and any(
        marker in message
        for marker in ("失败", "异常", "无法解析", "已失效", "内容为空")
    ):
        return _result_card(
            heading="115 转存失败",
            success=False,
            detail=_failure_detail(message),
        )
    return message


def _wrap_notify(
    plugin_cls: type[Any],
    formatter: Any,
    marker: str,
) -> None:
    original = getattr(plugin_cls, "_notify", None)
    if not callable(original) or getattr(original, marker, False):
        return

    @functools.wraps(original)
    def wrapped(self: Any, *args: Any, **kwargs: Any) -> Any:
        _, text, _ = _notification_args(args, kwargs)
        rendered = formatter(text)
        if rendered is None:
            logger.info("%s duplicate_hdhive_stage_suppressed", _PREFIX)
            return None
        call_args, call_kwargs = _with_text(args, kwargs, rendered)
        return original(self, *call_args, **call_kwargs)

    setattr(wrapped, marker, True)
    plugin_cls._notify = wrapped


def _wrap_cloud115_transfer_logging(plugin_cls: type[Any]) -> None:
    """Capture names per invocation without mutating shared plugin instances.

    Flush the deferred success log before external notification delivery so
    a Telegram error cannot lose the successful transfer's inbox record.
    """

    original = getattr(plugin_cls, "_do_transfer", None)
    if not callable(original) or getattr(original, "__ep_transfer_name_patch__", False):
        return
    original_log = getattr(plugin_cls, "_log", None)
    original_notify = getattr(plugin_cls, "_notify", None)
    original_sync = getattr(plugin_cls, "_do_transfer_sync", None)
    if not callable(original_log) or not callable(original_notify):
        raise RuntimeError("Cloud115 notification hooks are unavailable")

    def flush(state: dict[str, Any]) -> None:
        pending, state["pending"] = state["pending"], []
        for log_args, log_kwargs in pending:
            call_args, call_kwargs = list(log_args), dict(log_kwargs)
            msg = call_args[0] if call_args else call_kwargs.get("msg", "")
            try:
                rendered = _enrich_cloud115_log(msg, state["names"])
            except Exception:
                rendered = msg
            if call_args:
                call_args[0] = rendered
            else:
                call_kwargs["msg"] = rendered
            original_log(state["plugin"], *call_args, **call_kwargs)

    @functools.wraps(original_log)
    def capture_log(self: Any, *args: Any, **kwargs: Any) -> Any:
        state = _TRANSFER_CONTEXT.get()
        msg = args[0] if args else kwargs.get("msg")
        if (state is not None and state["plugin"] is self
                and isinstance(msg, str) and msg.startswith("转存成功 →")):
            state["pending"].append((args, kwargs))
            return None
        return original_log(self, *args, **kwargs)

    @functools.wraps(original_notify)
    def capture_notify(self: Any, *args: Any, **kwargs: Any) -> Any:
        state = _TRANSFER_CONTEXT.get()
        if state is not None and state["plugin"] is self:
            _, text, _ = _notification_args(args, kwargs)
            names = _cloud115_transfer_names(text)
            if names:
                state["names"] = names
                flush(state)
        return original_notify(self, *args, **kwargs)

    @functools.wraps(original)
    def wrapped(self: Any, *args: Any, **kwargs: Any) -> Any:
        state = {"plugin": self, "pending": [], "names": []}
        token = _TRANSFER_CONTEXT.set(state)
        try:
            return original(self, *args, **kwargs)
        finally:
            try:
                flush(state)
            finally:
                _TRANSFER_CONTEXT.reset(token)

    setattr(wrapped, "__ep_transfer_name_patch__", True)
    plugin_cls._log = capture_log
    plugin_cls._notify = capture_notify
    plugin_cls._do_transfer = wrapped

    # HDHive's durable queue calls Cloud115's synchronous transfer helper
    # directly.  That path returns the authoritative file names but never
    # sends a Telegram card, so the card-based capture above cannot enrich its
    # system log.  Defer the generic success log until the result is available
    # and use the returned `files` list as the source of truth.
    if callable(original_sync) and not getattr(
        original_sync, "__ep_transfer_sync_name_patch__", False
    ):

        @functools.wraps(original_sync)
        def wrapped_sync(self: Any, *args: Any, **kwargs: Any) -> Any:
            state = {"plugin": self, "pending": [], "names": []}
            token = _TRANSFER_CONTEXT.set(state)
            try:
                result = original_sync(self, *args, **kwargs)
                if isinstance(result, Mapping) and result.get("status") == "success":
                    names = result.get("files") or []
                    state["names"] = [
                        _safe_text(item, _MAX_TITLE_LENGTH)
                        for item in names
                        if _safe_text(item, _MAX_TITLE_LENGTH)
                    ]
                return result
            finally:
                try:
                    flush(state)
                finally:
                    _TRANSFER_CONTEXT.reset(token)

        setattr(wrapped_sync, "__ep_transfer_sync_name_patch__", True)
        plugin_cls._do_transfer_sync = wrapped_sync


def install_transfer_notification_patch(app: Any | None = None) -> bool:
    """Install notification-only wrappers around HDHive and Cloud115."""

    global _INSTALLED
    with _INSTALL_LOCK:
        if _INSTALLED:
            return True
        try:
            from app.plugins.cloud115.plugin import Cloud115Plugin
            from app.plugins.hdhive.plugin import HDHivePlugin
        except Exception as exc:
            logger.warning(
                "%s install_import_failed error=%s",
                _PREFIX,
                type(exc).__name__,
            )
            return False

        _wrap_notify(
            HDHivePlugin,
            _format_hdhive,
            "__ep_transfer_notification_hdhive__",
        )
        _wrap_notify(
            Cloud115Plugin,
            _format_cloud115,
            "__ep_transfer_notification_cloud115__",
        )
        _wrap_cloud115_transfer_logging(Cloud115Plugin)
        _INSTALLED = True
        if app is not None:
            app.state.ep_transfer_notification_patch = "installed"
        logger.info("%s installed", _PREFIX)
        return True


__all__ = ["install_transfer_notification_patch"]
