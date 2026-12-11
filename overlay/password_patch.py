"""Align Telegram password changes with the user-center web flow.

Vendor ``cmd_password`` diverges from ``POST /api/user/password``:

* interactive menu never arms input state, so follow-up messages are ignored
* Emby payload only sends ``NewPw`` (web sends ``Id`` + ``CurrentPw`` + ``NewPw``)
* copy / validation do not match the profile modal

This overlay replaces the TG password entry points with the web semantics while
leaving other bot commands untouched.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Mapping
from typing import Any, Callable

logger = logging.getLogger(__name__)

MIN_PASSWORD_LEN = 8
STATE_OLD = "ep_change_pwd_old"
STATE_NEW = "ep_change_pwd_new"
STATE_CONFIRM = "ep_change_pwd_confirm"
_PASSWORD_STATES = {STATE_OLD, STATE_NEW, STATE_CONFIRM}

_HELP_TEXT = (
    "🔐 <b>修改密码</b>\n\n"
    "与用户中心一致，请按提示逐步输入：\n"
    "1. 当前密码\n"
    "2. 新密码（至少 8 位）\n"
    "3. 确认新密码\n\n"
    "也可直接发送：\n"
    "<code>/password 当前密码 新密码</code>"
)


def _as_text(value: Any) -> str:
    if value is None:
        return ""
    return str(value)


def _cancel_markup() -> dict[str, Any]:
    return {
        "inline_keyboard": [
            [{"text": "❌ 取消", "callback_data": "ub_cancel_state"}]
        ]
    }


def _back_markup() -> dict[str, Any]:
    return {
        "inline_keyboard": [
            [{"text": "🔙 返回", "callback_data": "ub_back_menu"}]
        ]
    }


def _clear_state(vendor: Any, tg_user_id: Any) -> None:
    try:
        states = getattr(vendor, "_user_state", None)
        if isinstance(states, dict):
            states.pop(str(tg_user_id), None)
            return
    except Exception:
        pass
    getter = getattr(vendor, "_get_user_state", None)
    setter = getattr(vendor, "_set_user_state", None)
    if callable(getter) and callable(setter):
        try:
            # Best-effort clear when the dict is not directly exposed.
            states = getattr(vendor, "_user_state", None)
            if isinstance(states, dict):
                states.pop(str(tg_user_id), None)
        except Exception:
            pass


def _set_state(vendor: Any, tg_user_id: Any, state: dict[str, Any]) -> None:
    setter = getattr(vendor, "_set_user_state", None)
    if callable(setter):
        setter(tg_user_id, state)
        return
    states = getattr(vendor, "_user_state", None)
    if isinstance(states, dict):
        import time

        payload = dict(state)
        payload.setdefault("_ts", time.time())
        states[str(tg_user_id)] = payload


def _get_state(vendor: Any, tg_user_id: Any) -> Mapping[str, Any] | None:
    getter = getattr(vendor, "_get_user_state", None)
    if callable(getter):
        try:
            state = getter(tg_user_id)
        except Exception:
            return None
        return state if isinstance(state, Mapping) else None
    states = getattr(vendor, "_user_state", None)
    if isinstance(states, dict):
        state = states.get(str(tg_user_id))
        return state if isinstance(state, Mapping) else None
    return None


def _send(
    vendor: Any,
    chat_id: Any,
    text: str,
    *,
    reply_markup: dict[str, Any] | None = None,
    msg_id: Any | None = None,
) -> None:
    if msg_id is not None:
        reply = getattr(vendor, "_reply", None)
        if callable(reply):
            try:
                reply(chat_id, text, reply_markup, msg_id=msg_id)
                return
            except TypeError:
                try:
                    reply(chat_id, text, reply_markup, msg_id)
                    return
                except Exception:
                    pass
            except Exception:
                pass
        edit = getattr(vendor, "_edit", None)
        if callable(edit):
            try:
                edit(chat_id, msg_id, text, reply_markup)
                return
            except Exception:
                pass
    sender = getattr(vendor, "_send", None)
    if callable(sender):
        try:
            if reply_markup is None:
                sender(chat_id, text)
            else:
                sender(chat_id, text, reply_markup=reply_markup)
        except TypeError:
            try:
                sender(chat_id, text, reply_markup)
            except Exception:
                logger.warning("[EP-PASSWORD] send_failed")
        except Exception:
            logger.warning("[EP-PASSWORD] send_failed")


def _binding_alive(vendor: Any, binding: Mapping[str, Any] | None) -> bool:
    if not binding:
        return False
    checker = getattr(vendor, "_check_emby_account", None)
    if not callable(checker):
        return True
    try:
        return bool(checker(binding))
    except Exception:
        return True


def _update_init_password(
    vendor: Any, binding: Mapping[str, Any], tg_user_id: Any, new_pwd: str
) -> None:
    if not binding.get("init_password"):
        return
    try:
        from app.core.crypto_utils import encrypt_value
        from app.core.database import SYSTEM_DB_PATH, get_db_connection
    except Exception:
        return
    try:
        conn = get_db_connection(SYSTEM_DB_PATH)
        conn.execute(
            "UPDATE tg_user_bindings SET init_password = ? WHERE tg_user_id = ?",
            (encrypt_value(new_pwd), str(tg_user_id)),
        )
        conn.commit()
        conn.close()
    except Exception:
        logger.warning("[EP-PASSWORD] init_password_update_failed")


def change_emby_password(
    vendor: Any,
    *,
    username: str,
    user_id: str,
    old_password: str,
    new_password: str,
) -> tuple[bool, str]:
    """Mirror ``api_user_self_password`` Emby semantics."""

    new_password = _as_text(new_password)
    old_password = _as_text(old_password)
    if not old_password:
        return False, "请输入旧密码"
    if len(new_password) < MIN_PASSWORD_LEN:
        return False, f"新密码至少 {MIN_PASSWORD_LEN} 位"
    if new_password == old_password:
        return False, "新密码不能与当前密码相同"

    cfg = getattr(vendor, "cfg", None)
    requests_mod = getattr(vendor, "requests", None)
    media_api = getattr(vendor, "media_api", None)
    if cfg is None or requests_mod is None or media_api is None:
        return False, "修改密码失败，请稍后重试"

    try:
        host = _as_text(cfg.get("emby_host")).rstrip("/")
    except Exception:
        host = ""
    if not host:
        return False, "修改密码失败，请稍后重试"

    auth_headers = {
        "X-Emby-Authorization": (
            'MediaBrowser Client="EmbyPulse", Device="TGBot", '
            'DeviceId="UserBotPassword", Version="2.0"'
        )
    }
    try:
        auth_res = requests_mod.post(
            f"{host}/emby/Users/AuthenticateByName",
            json={"Username": username, "Pw": old_password},
            headers=auth_headers,
            timeout=10,
        )
    except Exception:
        logger.warning("[EP-PASSWORD] auth_request_failed")
        return False, "修改密码失败，请稍后重试"
    if getattr(auth_res, "status_code", None) != 200:
        return False, "当前密码错误，请检查后重试"

    try:
        res = media_api.post(
            f"/Users/{user_id}/Password",
            json={
                "Id": user_id,
                "CurrentPw": old_password,
                "NewPw": new_password,
            },
            timeout=10,
        )
    except TypeError:
        try:
            res = media_api.post(
                f"/Users/{user_id}/Password",
                json={
                    "Id": user_id,
                    "CurrentPw": old_password,
                    "NewPw": new_password,
                },
            )
        except Exception:
            logger.warning("[EP-PASSWORD] password_request_failed")
            return False, "修改密码失败，请稍后重试"
    except Exception:
        logger.warning("[EP-PASSWORD] password_request_failed")
        return False, "修改密码失败，请稍后重试"

    status = getattr(res, "status_code", None)
    if status in (200, 204):
        return True, "密码已修改"
    logger.warning("[EP-PASSWORD] password_status_%s", status)
    return False, "修改密码失败，请稍后重试"


def _start_interactive(
    vendor: Any,
    chat_id: Any,
    tg_user_id: Any,
    *,
    msg_id: Any | None = None,
) -> None:
    _set_state(vendor, tg_user_id, {"action": STATE_OLD})
    _send(
        vendor,
        chat_id,
        "🔐 <b>修改密码</b>\n\n请输入当前密码：",
        reply_markup=_cancel_markup(),
        msg_id=msg_id,
    )


def cmd_password_aligned(
    vendor: Any, chat_id: Any, tg_user_id: Any, args: Any = ""
) -> None:
    """Replacement for vendor ``cmd_password``."""

    get_binding = getattr(vendor, "_get_binding", None)
    binding = get_binding(tg_user_id) if callable(get_binding) else None
    if not binding:
        _send(vendor, chat_id, "❌ 请先绑定账号")
        return
    if not _binding_alive(vendor, binding):
        unbind = getattr(vendor, "_unbind_user", None)
        if callable(unbind):
            try:
                unbind(tg_user_id)
            except Exception:
                pass
        menu = getattr(vendor, "_main_menu_keyboard", None)
        markup = None
        if callable(menu):
            try:
                markup = menu(None)
            except Exception:
                markup = None
        _send(
            vendor,
            chat_id,
            "⚠️ 你的 Emby 账号已被删除，绑定已自动解除。请联系管理员。",
            reply_markup=markup,
        )
        return

    uname = _as_text(binding.get("emby_username"))
    uid = _as_text(binding.get("emby_user_id"))
    state = _get_state(vendor, tg_user_id)
    action = _as_text(state.get("action") if state else "")
    text = _as_text(args).strip()

    if action == STATE_OLD:
        if not text:
            _send(
                vendor,
                chat_id,
                "❌ 请输入当前密码：",
                reply_markup=_cancel_markup(),
            )
            return
        _set_state(
            vendor,
            tg_user_id,
            {"action": STATE_NEW, "old_pwd": text},
        )
        _send(
            vendor,
            chat_id,
            "🔐 请输入新密码（至少 8 位）：",
            reply_markup=_cancel_markup(),
        )
        return

    if action == STATE_NEW:
        if len(text) < MIN_PASSWORD_LEN:
            _send(
                vendor,
                chat_id,
                f"❌ 新密码至少 {MIN_PASSWORD_LEN} 位，请重新输入：",
                reply_markup=_cancel_markup(),
            )
            return
        old_pwd = _as_text(state.get("old_pwd") if state else "")
        if text == old_pwd:
            _send(
                vendor,
                chat_id,
                "❌ 新密码不能与当前密码相同，请重新输入：",
                reply_markup=_cancel_markup(),
            )
            return
        _set_state(
            vendor,
            tg_user_id,
            {
                "action": STATE_CONFIRM,
                "old_pwd": old_pwd,
                "new_pwd": text,
            },
        )
        _send(
            vendor,
            chat_id,
            "🔐 <b>确认新密码</b>\n\n请再次输入新密码：",
            reply_markup=_cancel_markup(),
        )
        return

    if action == STATE_CONFIRM:
        new_pwd = _as_text(state.get("new_pwd") if state else "")
        old_pwd = _as_text(state.get("old_pwd") if state else "")
        if text != new_pwd:
            _clear_state(vendor, tg_user_id)
            _send(
                vendor,
                chat_id,
                "❌ 两次密码不一致，修改失败。",
                reply_markup=_back_markup(),
            )
            return
        ok, message = change_emby_password(
            vendor,
            username=uname,
            user_id=uid,
            old_password=old_pwd,
            new_password=new_pwd,
        )
        _clear_state(vendor, tg_user_id)
        if ok:
            _update_init_password(vendor, binding, tg_user_id, new_pwd)
            _send(
                vendor,
                chat_id,
                f"✅ <b>{message}</b>\n\n请妥善保管你的密码",
                reply_markup=_back_markup(),
            )
        else:
            _send(
                vendor,
                chat_id,
                f"❌ {message}",
                reply_markup=_back_markup(),
            )
        return

    # One-shot command: /password old new
    if not text or " " not in text:
        _start_interactive(vendor, chat_id, tg_user_id)
        return

    old_pwd, new_pwd = text.split(" ", 1)
    old_pwd = old_pwd.strip()
    new_pwd = new_pwd.strip()
    if not old_pwd:
        _send(vendor, chat_id, "❌ 请输入旧密码", reply_markup=_back_markup())
        return
    if len(new_pwd) < MIN_PASSWORD_LEN:
        _send(
            vendor,
            chat_id,
            f"❌ 新密码至少 {MIN_PASSWORD_LEN} 位，请检查后重试",
            reply_markup=_back_markup(),
        )
        return
    ok, message = change_emby_password(
        vendor,
        username=uname,
        user_id=uid,
        old_password=old_pwd,
        new_password=new_pwd,
    )
    _clear_state(vendor, tg_user_id)
    if ok:
        _update_init_password(vendor, binding, tg_user_id, new_pwd)
        _send(
            vendor,
            chat_id,
            f"✅ <b>{message}</b>\n\n请妥善保管你的密码",
            reply_markup=_back_markup(),
        )
    else:
        _send(
            vendor,
            chat_id,
            f"❌ {message}",
            reply_markup=_back_markup(),
        )


def _message_text(message: Mapping[str, Any]) -> str:
    text = message.get("text")
    if text is None:
        text = message.get("caption")
    return _as_text(text).strip()


def _message_ids(message: Mapping[str, Any]) -> tuple[str, str] | None:
    sender = message.get("from")
    chat = message.get("chat")
    if not isinstance(sender, Mapping) or sender.get("id") is None:
        return None
    if not isinstance(chat, Mapping) or chat.get("id") is None:
        return None
    return str(chat.get("id")), str(sender.get("id"))


def install_password_patch(vendor_module: Any | None = None) -> bool:
    """Install reversible password-change alignment hooks."""

    if vendor_module is None:
        try:
            from app.services import user_bot_service as vendor_module
        except Exception as exc:
            logger.warning("[EP-PASSWORD] vendor_import_failed")
            print(f"[EP-PASSWORD] vendor_import_failed: {exc}", flush=True)
            return False

    if getattr(vendor_module, "_ep_password_patch_installed", False):
        return True

    if not hasattr(vendor_module, "cmd_password"):
        logger.warning("[EP-PASSWORD] cmd_password_missing")
        print("[EP-PASSWORD] cmd_password_missing", flush=True)
        return False

    original_cmd = vendor_module.cmd_password

    @functools.wraps(original_cmd)
    def cmd_wrapper(chat_id, tg_user_id, args=""):
        return cmd_password_aligned(vendor_module, chat_id, tg_user_id, args)

    vendor_module.cmd_password = cmd_wrapper
    vendor_module._ep_password_cmd_original = original_cmd

    user_bot_cls = getattr(vendor_module, "UserBot", None)
    if user_bot_cls is not None:
        original_on_message = getattr(user_bot_cls, "_on_message", None)
        original_on_callback = getattr(user_bot_cls, "_on_callback", None)

        if callable(original_on_message):

            @functools.wraps(original_on_message)
            def on_message(bot_self: Any, message: Any) -> Any:
                if isinstance(message, Mapping):
                    ids = _message_ids(message)
                    if ids is not None:
                        chat_id, tg_user_id = ids
                        state = _get_state(vendor_module, tg_user_id)
                        action = _as_text(state.get("action") if state else "")
                        text = _message_text(message)
                        if action in _PASSWORD_STATES:
                            # Keep slash-commands available to cancel/switch.
                            if text.startswith("/") and not (
                                text.startswith("/password")
                                or text.startswith("/密码")
                            ):
                                _clear_state(vendor_module, tg_user_id)
                                return original_on_message(bot_self, message)
                            if text.startswith("/password") or text.startswith(
                                "/密码"
                            ):
                                args = (
                                    text.split(None, 1)[1]
                                    if len(text.split(None, 1)) > 1
                                    else ""
                                )
                                return cmd_password_aligned(
                                    vendor_module, chat_id, tg_user_id, args
                                )
                            return cmd_password_aligned(
                                vendor_module, chat_id, tg_user_id, text
                            )
                return original_on_message(bot_self, message)

            user_bot_cls._on_message = on_message
            vendor_module._ep_password_on_message_original = original_on_message

        if callable(original_on_callback):

            @functools.wraps(original_on_callback)
            def on_callback(bot_self: Any, callback_query: Any) -> Any:
                if isinstance(callback_query, Mapping):
                    data = _as_text(callback_query.get("data"))
                    if data == "ub_menu_password":
                        cq_id = callback_query.get("id")
                        message = callback_query.get("message")
                        sender = callback_query.get("from")
                        tg_api = getattr(vendor_module, "_tg_api", None)
                        if callable(tg_api) and cq_id is not None:
                            try:
                                tg_api(
                                    "answerCallbackQuery",
                                    {"callback_query_id": cq_id},
                                )
                            except Exception:
                                pass
                        if not isinstance(message, Mapping) or not isinstance(
                            sender, Mapping
                        ):
                            return None
                        chat = message.get("chat")
                        if not isinstance(chat, Mapping):
                            return None
                        chat_id = str(chat.get("id"))
                        msg_id = message.get("message_id")
                        tg_user_id = str(sender.get("id"))
                        get_binding = getattr(vendor_module, "_get_binding", None)
                        binding = (
                            get_binding(tg_user_id)
                            if callable(get_binding)
                            else None
                        )
                        if not binding:
                            _send(
                                vendor_module,
                                chat_id,
                                "❌ 请先绑定账号",
                                reply_markup=_back_markup(),
                                msg_id=msg_id,
                            )
                            return None
                        _start_interactive(
                            vendor_module,
                            chat_id,
                            tg_user_id,
                            msg_id=msg_id,
                        )
                        return None
                return original_on_callback(bot_self, callback_query)

            user_bot_cls._on_callback = on_callback
            vendor_module._ep_password_on_callback_original = (
                original_on_callback
            )

    vendor_module._ep_password_patch_installed = True
    msg = "[EP-PASSWORD] patch_installed"
    logger.info(msg)
    print(msg, flush=True)
    return True


def ensure_password_patch(app: Any | None = None) -> bool:
    ok = install_password_patch()
    if app is not None:
        try:
            app.state.ep_password_patch = "installed" if ok else "failed"
        except Exception:
            pass
    return ok


__all__ = [
    "MIN_PASSWORD_LEN",
    "change_emby_password",
    "cmd_password_aligned",
    "ensure_password_patch",
    "install_password_patch",
]
