"""Dedicated Telegram user-bot 115 binding flow.

The vendor user bot is bytecode-only, so this module installs a reversible
monkeypatch at process start, next to :mod:`overlay.tg_integration`.

It adds:

* a ``绑定 115`` button on the ``/start`` main menu;
* a ``/bind115`` command registered through ``setMyCommands``;
* a private-chat-only binding card with status, QR scan, refresh and a
  confirmed unbind;
* a portal fallback link from ``user_bot_portal_url``.

QR creation, polling, final binding and unbinding are delegated to the
existing :class:`overlay.cms_client.CMSClient`; no 115 protocol is
reimplemented here.
"""

from __future__ import annotations

import html
import logging
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

LOG = logging.getLogger("ep115.bind115")

CALLBACK_PREFIX = "ep115b:"
CALLBACK_OPEN = "ep115b:open"
CALLBACK_QR = "ep115b:qr"
CALLBACK_STATUS = "ep115b:status"
CALLBACK_UNBIND = "ep115b:unbind"
CALLBACK_UNBIND_YES = "ep115b:unbind_yes"
CALLBACK_UNBIND_NO = "ep115b:unbind_no"
CALLBACK_QR_CANCEL = "ep115b:qrcancel"

BIND_COMMAND = "bind115"
BIND_COMMAND_DESCRIPTION = "绑定 115 账号"

PRIVATE_ONLY_TEXT = "请私聊机器人完成 115 绑定"
UNBOUND_EMBY_TEXT = (
    "你还没有绑定 Emby 账号，请先发送 /bind 完成 Emby 绑定，"
    "再来绑定 115。"
)

_MENU_BUTTON = {"text": "🔗 绑定 115", "callback_data": CALLBACK_OPEN}
_EMBY_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


def _text(value: Any) -> str:
    return html.escape(str(value), quote=False)


def _field(value: Any, *names: str, default: Any = None) -> Any:
    if isinstance(value, Mapping):
        for name in names:
            if name in value:
                return value[name]
    for name in names:
        if hasattr(value, name):
            return getattr(value, name)
    return default


def _api_payload(result: Any) -> Mapping[str, Any]:
    if isinstance(result, Mapping):
        return result
    try:
        payload = result.json()
    except Exception:
        return {}
    return payload if isinstance(payload, Mapping) else {}


@dataclass
class _Status:
    state: str
    emby_name: str
    user_name: str | None = None
    client_label: str | None = None
    detail: str | None = None


@dataclass
class _QrState:
    tg_user_id: str
    chat_id: str
    message_id: int | None = None
    abort: threading.Event = field(default_factory=threading.Event)
    context: dict[str, Any] | None = None
    active: bool = True


class Bind115Service:
    """Install and own the user-bot ``/bind115`` feature."""

    def __init__(
        self,
        vendor: Any,
        cms: Any,
        settings: Any = None,
        *,
        integration: Any = None,
        thread_factory: Callable[..., Any] = threading.Thread,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
        poll_interval: float = 2.0,
    ) -> None:
        self.vendor = vendor
        self.cms = cms
        self.settings = settings
        self.integration = integration
        self.thread_factory = thread_factory
        self.clock = clock
        self.sleeper = sleeper
        self.poll_interval = max(0.5, float(poll_interval))
        self._lock = threading.RLock()
        self._states: dict[str, _QrState] = {}
        self._originals: dict[str, Any] = {}
        self._wrappers: dict[str, Any] = {}
        self._installed = False

    # ------------------------------------------------------------------
    # installation
    # ------------------------------------------------------------------
    def install(self) -> "Bind115Service":
        existing = getattr(self.vendor, "_ep115_bind115", None)
        if existing is not None:
            return existing
        if self._installed:
            return self

        bot_class = getattr(self.vendor, "UserBot", None)
        if bot_class is None:
            raise RuntimeError("vendor user bot class is unavailable")

        self._originals = {
            "_on_message": bot_class._on_message,
            "_on_callback": bot_class._on_callback,
            "_set_commands": bot_class._set_commands,
        }
        main_menu = getattr(self.vendor, "_main_menu_keyboard", None)
        if callable(main_menu):
            self._originals["_main_menu_keyboard"] = main_menu

        self._wrappers = {
            "_on_message": self._wrap_on_message(
                self._originals["_on_message"]
            ),
            "_on_callback": self._wrap_on_callback(
                self._originals["_on_callback"]
            ),
            "_set_commands": self._wrap_set_commands(
                self._originals["_set_commands"]
            ),
        }
        if "_main_menu_keyboard" in self._originals:
            self._wrappers["_main_menu_keyboard"] = self._wrap_main_menu(
                self._originals["_main_menu_keyboard"]
            )

        bot_class._on_message = self._wrappers["_on_message"]
        bot_class._on_callback = self._wrappers["_on_callback"]
        bot_class._set_commands = self._wrappers["_set_commands"]
        if "_main_menu_keyboard" in self._wrappers:
            self.vendor._main_menu_keyboard = self._wrappers[
                "_main_menu_keyboard"
            ]
        self.vendor._ep115_bind115 = self
        self._installed = True
        return self

    def uninstall(self) -> None:
        if not self._installed:
            return
        bot_class = getattr(self.vendor, "UserBot", None)
        for name in ("_on_message", "_on_callback", "_set_commands"):
            if bot_class is not None and (
                getattr(bot_class, name) is self._wrappers.get(name)
            ):
                setattr(bot_class, name, self._originals[name])
        if (
            "_main_menu_keyboard" in self._wrappers
            and getattr(self.vendor, "_main_menu_keyboard", None)
            is self._wrappers["_main_menu_keyboard"]
        ):
            self.vendor._main_menu_keyboard = self._originals[
                "_main_menu_keyboard"
            ]
        if getattr(self.vendor, "_ep115_bind115", None) is self:
            delattr(self.vendor, "_ep115_bind115")
        self._installed = False

    def _wrap_main_menu(self, original: Callable[..., Any]) -> Any:
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            result = original(*args, **kwargs)
            try:
                return self._append_menu_button(result)
            except Exception:
                LOG.exception("[EP115-BIND115] menu_append_failed")
                return result

        return wrapped

    def _wrap_on_message(self, original: Callable[..., Any]) -> Any:
        def wrapped(bot_self: Any, message: Any) -> Any:
            if self._is_bind_command(message):
                try:
                    self.handle_command(message)
                except Exception:
                    LOG.exception("[EP115-BIND115] command_failed")
                return None
            return original(bot_self, message)

        return wrapped

    def _wrap_on_callback(self, original: Callable[..., Any]) -> Any:
        def wrapped(bot_self: Any, callback_query: Any) -> Any:
            data = str(_field(callback_query, "data", default="") or "")
            if not data.startswith(CALLBACK_PREFIX):
                return original(bot_self, callback_query)
            try:
                self.handle_callback(callback_query)
            except Exception:
                LOG.exception("[EP115-BIND115] callback_failed")
                self._answer_callback(
                    _field(callback_query, "id", default=""),
                    "处理失败，请稍后重试",
                    alert=True,
                )
            return None

        return wrapped

    def _wrap_set_commands(self, original: Callable[..., Any]) -> Any:
        def wrapped(bot_self: Any) -> Any:
            result = original(bot_self)
            try:
                self._ensure_command_registered()
            except Exception:
                LOG.exception("[EP115-BIND115] set_commands_failed")
            return result

        return wrapped

    def _ensure_command_registered(self) -> None:
        payload = _api_payload(
            self.vendor._tg_api("getMyCommands", {})
        )
        commands = payload.get("result")
        if payload.get("ok") is not True or not isinstance(commands, list):
            # Never overwrite a working command list from an empty/failed read.
            LOG.warning("[EP115-BIND115] get_commands_unavailable")
            return
        cleaned: list[dict[str, str]] = []
        for item in commands:
            if not isinstance(item, Mapping):
                continue
            name = str(item.get("command") or "").strip()
            if not name:
                continue
            cleaned.append(
                {
                    "command": name,
                    "description": str(item.get("description") or ""),
                }
            )
        if any(item["command"] == BIND_COMMAND for item in cleaned):
            return
        cleaned.append(
            {
                "command": BIND_COMMAND,
                "description": BIND_COMMAND_DESCRIPTION,
            }
        )
        self.vendor._tg_api("setMyCommands", {"commands": cleaned})

    def _append_menu_button(self, menu: Any) -> Any:
        if not isinstance(menu, Mapping):
            menu = {"inline_keyboard": []}
        rows = []
        for row in menu.get("inline_keyboard") or []:
            rows.append(list(row) if isinstance(row, (list, tuple)) else [row])
        for row in rows:
            for button in row:
                if (
                    isinstance(button, Mapping)
                    and button.get("callback_data") == CALLBACK_OPEN
                ):
                    return menu
        rows.append([dict(_MENU_BUTTON)])
        result = dict(menu)
        result["inline_keyboard"] = rows
        return result

    # ------------------------------------------------------------------
    # message / callback routing
    # ------------------------------------------------------------------
    @staticmethod
    def _is_bind_command(message: Any) -> bool:
        text = _field(message, "text", default="")
        if not isinstance(text, str) or not text.strip():
            return False
        token = text.strip().split(None, 1)[0].split("@", 1)[0].lower()
        return token in {"/bind115", "/bind_115", "/绑定115"}

    def handle_command(self, message: Any) -> None:
        chat = _field(message, "chat", default={}) or {}
        chat_id = _field(chat, "id", default=None)
        chat_type = str(_field(chat, "type", default="") or "")
        sender = _field(message, "from", default={}) or {}
        tg_user_id = _field(sender, "id", default=None) or chat_id
        if chat_id is None or tg_user_id is None:
            return
        if chat_type != "private":
            self._send_text(chat_id, PRIVATE_ONLY_TEXT)
            return
        self._send_card(chat_id, tg_user_id)

    def handle_callback(self, callback_query: Any) -> None:
        data = str(_field(callback_query, "data", default="") or "")
        callback_id = str(_field(callback_query, "id", default="") or "")
        message = _field(callback_query, "message", default={}) or {}
        chat = _field(message, "chat", default={}) or {}
        chat_id = _field(chat, "id", default=None)
        chat_type = str(_field(chat, "type", default="") or "")
        message_id = _field(message, "message_id", default=None)
        sender = _field(callback_query, "from", default={}) or {}
        tg_user_id = _field(sender, "id", default=None) or chat_id

        if chat_type != "private":
            self._answer_callback(callback_id, PRIVATE_ONLY_TEXT, alert=True)
            if chat_id is not None:
                self._send_text(chat_id, PRIVATE_ONLY_TEXT)
            return
        if chat_id is None or tg_user_id is None:
            self._answer_callback(callback_id, "操作不可用", alert=True)
            return

        if data == CALLBACK_OPEN:
            self._answer_callback(callback_id, "")
            self._send_card(chat_id, tg_user_id, message_id=message_id)
            return
        if data == CALLBACK_STATUS:
            self._answer_callback(callback_id, "已刷新")
            self._send_card(chat_id, tg_user_id, message_id=message_id)
            return
        if data == CALLBACK_QR:
            self._answer_callback(callback_id, "正在生成二维码…")
            self._start_qr(chat_id, tg_user_id, message_id)
            return
        if data == CALLBACK_QR_CANCEL:
            self._cancel_qr(tg_user_id, chat_id, message_id)
            self._answer_callback(callback_id, "已取消扫码")
            return
        if data == CALLBACK_UNBIND:
            self._answer_callback(callback_id, "")
            self._show_unbind_confirm(
                chat_id, tg_user_id, message_id
            )
            return
        if data == CALLBACK_UNBIND_YES:
            self._answer_callback(callback_id, "")
            self._perform_unbind(chat_id, tg_user_id, message_id)
            return
        if data == CALLBACK_UNBIND_NO:
            self._answer_callback(callback_id, "已取消解绑")
            self._send_card(chat_id, tg_user_id, message_id=message_id)
            return
        self._answer_callback(callback_id, "操作已失效", alert=True)

    # ------------------------------------------------------------------
    # card rendering
    # ------------------------------------------------------------------
    def _binding_identity(self, tg_user_id: Any) -> dict[str, str] | None:
        try:
            binding = self.vendor._get_binding(str(tg_user_id))
        except Exception:
            LOG.warning("[EP115-BIND115] binding_lookup_failed")
            return None
        emby_id = _field(binding, "emby_user_id", default=None)
        if not isinstance(emby_id, str) or not _EMBY_ID.fullmatch(emby_id):
            return None
        name = (
            _field(binding, "emby_username", "username", default=None)
            or emby_id
        )
        return {"emby_id": emby_id, "emby_name": str(name)}

    def _resolve_status(self, emby_id: str, emby_name: str) -> _Status:
        try:
            raw = self.cms.get_binding_status(emby_id, check_account=True)
        except Exception:
            LOG.warning("[EP115-BIND115] status_lookup_failed")
            return _Status(
                "error", emby_name, detail="状态查询失败，请稍后刷新"
            )
        if not isinstance(raw, Mapping):
            return _Status(
                "error", emby_name, detail="状态返回异常，请稍后刷新"
            )
        user_name = raw.get("115_user_name")
        client_label = raw.get("client_label")
        if not raw.get("bound"):
            return _Status("unbound", emby_name)
        account_ok = raw.get("account_ok")
        account_status = str(raw.get("account_status") or "")
        detail = None
        if account_status == "invalid":
            account_ok = False
        if account_ok is False:
            detail = raw.get("account_message") or "115 登录凭证已失效"
            return _Status(
                "error",
                emby_name,
                str(user_name) if user_name else None,
                str(client_label) if client_label else None,
                str(detail),
            )
        if account_status == "unknown":
            detail = "115 状态暂未确认，可点击刷新重试"
        return _Status(
            "bound",
            emby_name,
            str(user_name) if user_name else None,
            str(client_label) if client_label else None,
            detail,
        )

    def _card(self, status: _Status) -> tuple[str, dict[str, Any]]:
        lines = ["🔗 <b>115 绑定</b>", ""]
        lines.append(f"Emby 账号：<b>{_text(status.emby_name)}</b>")
        if status.state == "bound":
            lines.append("115 状态：✅ <b>已绑定</b>")
            if status.user_name:
                lines.append(f"115 账号：{_text(status.user_name)}")
            if status.client_label:
                lines.append(f"客户端：{_text(status.client_label)}")
            if status.detail:
                lines.append(f"备注：{_text(status.detail)}")
        elif status.state == "unbound":
            lines.append("115 状态：⚪ <b>待绑定</b>")
            lines.append("尚未绑定 115，点击下方按钮扫码绑定。")
        else:
            lines.append("115 状态：⚠️ <b>异常</b>")
            if status.user_name:
                lines.append(f"115 账号：{_text(status.user_name)}")
            if status.detail:
                lines.append(f"原因：{_text(status.detail)}")

        rows: list[list[dict[str, Any]]] = []
        qr_text = "📱 重新扫码" if status.state != "unbound" else "📱 扫码绑定"
        rows.append(
            [
                {"text": qr_text, "callback_data": CALLBACK_QR},
                {"text": "🔄 刷新状态", "callback_data": CALLBACK_STATUS},
            ]
        )
        if status.state in {"bound", "error"}:
            rows.append(
                [
                    {
                        "text": "🗑 解绑 115",
                        "callback_data": CALLBACK_UNBIND,
                    }
                ]
            )
        portal = self._portal_url()
        if portal:
            rows.append([{"text": "🧩 网页版绑定", "url": portal}])
        return "\n".join(lines), {"inline_keyboard": rows}

    def _send_card(
        self,
        chat_id: Any,
        tg_user_id: Any,
        *,
        message_id: int | None = None,
    ) -> None:
        identity = self._binding_identity(tg_user_id)
        if identity is None:
            if message_id is not None:
                self._edit_text(chat_id, message_id, UNBOUND_EMBY_TEXT, None)
            else:
                self._send_text(chat_id, UNBOUND_EMBY_TEXT)
            return
        status = self._resolve_status(
            identity["emby_id"], identity["emby_name"]
        )
        text, markup = self._card(status)
        if message_id is not None:
            self._edit_text(chat_id, message_id, text, markup)
        else:
            self._send_text(chat_id, text, markup)

    def _show_unbind_confirm(
        self, chat_id: Any, tg_user_id: Any, message_id: int | None
    ) -> None:
        identity = self._binding_identity(tg_user_id)
        if identity is None:
            self._send_text(chat_id, UNBOUND_EMBY_TEXT)
            return
        status = self._resolve_status(
            identity["emby_id"], identity["emby_name"]
        )
        if status.state not in {"bound", "error"}:
            self._send_card(chat_id, tg_user_id, message_id=message_id)
            return
        text = (
            "⚠️ <b>确认解绑 115？</b>\n\n"
            f"Emby 账号：<b>{_text(identity['emby_name'])}</b>\n"
            "解绑后该 Emby 账号将无法通过 115 转存播放，"
            "需要重新扫码绑定才能恢复。"
        )
        markup = {
            "inline_keyboard": [
                [
                    {
                        "text": "确认解绑",
                        "callback_data": CALLBACK_UNBIND_YES,
                    },
                    {
                        "text": "取消",
                        "callback_data": CALLBACK_UNBIND_NO,
                    },
                ]
            ]
        }
        if message_id is not None:
            self._edit_text(chat_id, message_id, text, markup)
        else:
            self._send_text(chat_id, text, markup)

    def _perform_unbind(
        self, chat_id: Any, tg_user_id: Any, message_id: int | None
    ) -> None:
        identity = self._binding_identity(tg_user_id)
        if identity is None:
            self._send_text(chat_id, UNBOUND_EMBY_TEXT)
            return
        with self._lock:
            state = self._states.get(str(tg_user_id))
            if state is not None:
                state.abort.set()
        try:
            self.cms.unbind_115(identity["emby_id"])
        except Exception:
            LOG.warning("[EP115-BIND115] unbind_failed")
            text = "❌ 解绑失败，请稍后重试。"
            if message_id is not None:
                self._edit_text(
                    chat_id,
                    message_id,
                    text,
                    {
                        "inline_keyboard": [
                            [
                                {
                                    "text": "🔄 刷新状态",
                                    "callback_data": CALLBACK_STATUS,
                                }
                            ]
                        ]
                    },
                )
            else:
                self._send_text(chat_id, text)
            return
        self._send_text(
            chat_id,
            "✅ <b>115 解绑成功</b>\n\n"
            f"Emby 账号：<b>{_text(identity['emby_name'])}</b>",
        )
        self._send_card(chat_id, tg_user_id, message_id=message_id)

    # ------------------------------------------------------------------
    # QR flow
    # ------------------------------------------------------------------
    def _start_qr(
        self, chat_id: Any, tg_user_id: Any, message_id: int | None
    ) -> None:
        identity = self._binding_identity(tg_user_id)
        if identity is None:
            self._send_text(chat_id, UNBOUND_EMBY_TEXT)
            return
        with self._lock:
            current = self._states.get(str(tg_user_id))
            if current is not None and current.active:
                self._send_text(
                    chat_id,
                    "二维码已发送，请先完成扫码或点击「取消扫码」。",
                )
                return
            state = _QrState(
                tg_user_id=str(tg_user_id),
                chat_id=str(chat_id),
                message_id=message_id,
            )
            self._states[str(tg_user_id)] = state
        worker = self.thread_factory(
            target=self._qr_worker,
            args=(str(tg_user_id), identity, state),
            daemon=True,
        )
        worker.start()

    def _cancel_qr(
        self, tg_user_id: Any, chat_id: Any, message_id: int | None
    ) -> None:
        with self._lock:
            state = self._states.get(str(tg_user_id))
            if state is None:
                self._send_card(chat_id, tg_user_id, message_id=message_id)
                return
            state.abort.set()
        text = "已取消扫码。"
        markup = {
            "inline_keyboard": [
                [
                    {
                        "text": "📱 重新扫码",
                        "callback_data": CALLBACK_QR,
                    },
                    {
                        "text": "🔄 刷新状态",
                        "callback_data": CALLBACK_STATUS,
                    },
                ]
            ]
        }
        if state.message_id is not None:
            self._edit_text(chat_id, state.message_id, text, markup)
        else:
            self._send_text(chat_id, text, markup)

    def _qr_worker(
        self,
        tg_user_id: str,
        identity: Mapping[str, str],
        state: _QrState,
    ) -> None:
        context: dict[str, Any] | None = None
        terminal = False
        try:
            context = self.cms.start_qr(
                self._qr_app(), ttl_seconds=self._ttl()
            )
            state.context = context
            image = context.get("image_bytes")
            if not isinstance(image, (bytes, bytearray)) or not image:
                self._card_error(state, "二维码生成失败，请稍后重试。")
                terminal = True
                return
            markup = {
                "inline_keyboard": [
                    [
                        {
                            "text": "取消扫码",
                            "callback_data": CALLBACK_QR_CANCEL,
                        }
                    ]
                ]
            }
            if not self._send_photo(
                state.chat_id,
                bytes(image),
                "📱 请使用 115 App 扫码绑定。\n"
                "机器人会自动检测扫码结果。",
                markup,
            ):
                self._card_error(state, "二维码发送失败，请稍后重试。")
                terminal = True
                return
            self._card_note(
                state,
                "📱 二维码已发送，等待扫码…",
                {
                    "inline_keyboard": [
                        [
                            {
                                "text": "取消扫码",
                                "callback_data": CALLBACK_QR_CANCEL,
                            }
                        ]
                    ]
                },
            )

            deadline = self.clock() + self._ttl()
            while self.clock() < deadline:
                if state.abort.is_set():
                    terminal = True
                    return
                try:
                    status = self._poll_status(self.cms.poll_qr(context))
                except Exception as exc:
                    if type(exc).__name__ == "CMSTransientError":
                        self.sleeper(self.poll_interval)
                        continue
                    raise
                if status == "ready":
                    result = self.cms.complete_qr(
                        context, identity["emby_id"]
                    )
                    self._notify_bound(state, identity, result)
                    terminal = True
                    return
                if status == "expired":
                    self._card_error(
                        state, "二维码已过期，请重新生成。"
                    )
                    terminal = True
                    return
                if status == "failed":
                    self._card_error(state, "扫码失败，请重新尝试。")
                    terminal = True
                    return
                self.sleeper(self.poll_interval)
            if not state.abort.is_set():
                self._card_error(
                    state, "二维码已过期，请重新生成。"
                )
            terminal = True
        except Exception:
            LOG.exception("[EP115-BIND115] qr_worker_failed")
            if not state.abort.is_set():
                self._card_error(state, "绑定失败，请稍后重试。")
            terminal = True
        finally:
            if context is not None:
                try:
                    self.cms.cancel_qr(context)
                except Exception:
                    pass
            with self._lock:
                state.active = False
                if self._states.get(tg_user_id) is state:
                    self._states.pop(tg_user_id, None)
            if terminal:
                LOG.info("[EP115-BIND115] qr_finished")

    @staticmethod
    def _poll_status(result: Any) -> str:
        raw = _field(result, "status", default=result)
        value = str(raw or "").strip().lower()
        if value in {"ready", "confirmed", "success", "done"}:
            return "ready"
        if value in {"expired", "timeout", "cancelled", "canceled"}:
            return "expired"
        if value in {"failed", "error", "invalid"}:
            return "failed"
        return "pending"

    def _notify_bound(
        self,
        state: _QrState,
        identity: Mapping[str, str],
        result: Any,
    ) -> None:
        user_name = _field(
            result, "username", "user_name", default=None
        )
        lines = [
            "✅ <b>115 绑定成功</b>",
            "",
            f"Emby 账号：<b>{_text(identity['emby_name'])}</b>",
        ]
        if user_name:
            lines.append(f"115 账号：{_text(user_name)}")
        self._send_text(state.chat_id, "\n".join(lines))
        self._send_card(
            state.chat_id,
            state.tg_user_id,
            message_id=state.message_id,
        )

    def _card_note(
        self,
        state: _QrState,
        text: str,
        markup: Mapping[str, Any] | None,
    ) -> None:
        if state.message_id is not None:
            self._edit_text(
                state.chat_id, state.message_id, text, markup
            )

    def _card_error(self, state: _QrState, text: str) -> None:
        markup = {
            "inline_keyboard": [
                [
                    {
                        "text": "📱 重新扫码",
                        "callback_data": CALLBACK_QR,
                    },
                    {
                        "text": "🔄 刷新状态",
                        "callback_data": CALLBACK_STATUS,
                    },
                ]
            ]
        }
        if state.message_id is not None:
            self._edit_text(
                state.chat_id, state.message_id, text, markup
            )
        else:
            self._send_text(state.chat_id, text, markup)

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------
    def _qr_app(self) -> str:
        if self.integration is not None:
            helper = getattr(self.integration, "_cms_qr_app", None)
            if callable(helper):
                return str(helper())
        devices = getattr(self.settings, "qr_devices", None)
        if devices:
            values = list(devices)
            if values:
                return str(values[0])
        return "alipaymini"

    def _ttl(self) -> float:
        value = getattr(self.settings, "session_ttl_seconds", 600)
        try:
            ttl = float(value)
        except (TypeError, ValueError):
            ttl = 600.0
        return min(900.0, max(60.0, ttl))

    def _portal_url(self) -> str:
        cfg = getattr(self.vendor, "cfg", None)
        value = ""
        if isinstance(cfg, Mapping):
            value = str(cfg.get("user_bot_portal_url") or "").strip()
        if value.startswith("https://") or value.startswith("http://"):
            return value
        return ""

    def _send_text(
        self,
        chat_id: Any,
        text: str,
        markup: Mapping[str, Any] | None = None,
    ) -> None:
        payload: dict[str, Any] = {
            "chat_id": str(chat_id),
            "text": text,
            "parse_mode": "HTML",
        }
        if markup is not None:
            payload["reply_markup"] = dict(markup)
        self.vendor._tg_api("sendMessage", payload)

    def _edit_text(
        self,
        chat_id: Any,
        message_id: int,
        text: str,
        markup: Mapping[str, Any] | None,
    ) -> None:
        payload: dict[str, Any] = {
            "chat_id": str(chat_id),
            "message_id": int(message_id),
            "text": text,
            "parse_mode": "HTML",
        }
        if markup is not None:
            payload["reply_markup"] = dict(markup)
        self.vendor._tg_api("editMessageText", payload)

    def _answer_callback(
        self, callback_id: str, text: str, *, alert: bool = False
    ) -> None:
        if not callback_id:
            return
        payload: dict[str, Any] = {
            "callback_query_id": str(callback_id),
        }
        if text:
            payload["text"] = text
        if alert:
            payload["show_alert"] = True
        self.vendor._tg_api("answerCallbackQuery", payload)

    def _send_photo(
        self,
        chat_id: Any,
        image: bytes,
        caption: str,
        markup: Mapping[str, Any] | None,
    ) -> bool:
        try:
            cfg = getattr(self.vendor, "cfg", None)
            token = (
                cfg.get("tg_user_bot_token")
                if isinstance(cfg, Mapping)
                else None
            )
            session = getattr(self.vendor, "_tg_session", None)
            if not token or session is None:
                return False
            mime = (
                "image/png"
                if image.startswith(b"\x89PNG\r\n\x1a\n")
                else "image/jpeg"
            )
            data: dict[str, Any] = {
                "chat_id": str(chat_id),
                "caption": caption,
                "parse_mode": "HTML",
            }
            if markup is not None:
                import json

                data["reply_markup"] = json.dumps(
                    dict(markup), ensure_ascii=False
                )
            response = session.post(
                f"https://api.telegram.org/bot{token}/sendPhoto",
                data=data,
                files={"photo": ("115-qrcode.png", image, mime)},
                timeout=20,
            )
            payload = _api_payload(response)
            return payload.get("ok") is True
        except Exception:
            LOG.warning("[EP115-BIND115] send_photo_failed")
            return False


def install_bind115(
    vendor_module: Any,
    cms_client: Any,
    settings: Any,
    *,
    integration: Any = None,
    thread_factory: Callable[..., Any] = threading.Thread,
    clock: Callable[[], float] = time.monotonic,
    sleeper: Callable[[float], None] = time.sleep,
) -> Bind115Service:
    service = Bind115Service(
        vendor_module,
        cms_client,
        settings,
        integration=integration,
        thread_factory=thread_factory,
        clock=clock,
        sleeper=sleeper,
    )
    return service.install()
