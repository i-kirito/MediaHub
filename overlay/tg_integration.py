"""Telegram-only 115 binding integration for the Emby Pulse overlay.

The vendor application is distributed as bytecode, so this module installs a
small, reversible monkeypatch at process start.  It deliberately does not
modify vendor files or expose CMS credentials, QR parameters, or 115 cookies
to Telegram clients.

Expected collaborators:

* ``cms_client.start_qr(app, ttl_seconds=remaining) -> qr_context``
* ``cms_client.poll_qr(qr_context) -> status/result``
* ``cms_client.complete_qr(qr_context, emby_id) -> result``
* ``cms_client.bind_cookie(cookie, app, emby_id) -> result``
* ``session_store.issue(emby_id, username, client_ip) -> token``
* ``session_store.snapshot(token, client_ip) -> session``
* ``session_store.mark_bound(token, details)``
* ``session_store.cancel(token, client_ip)``

The synthetic ``client_ip`` used for Telegram sessions is ``tg:<user_id>``.
It is an opaque equality key, not a network address.
"""

from __future__ import annotations

import base64
import copy
import functools
import html
import json
import re
import threading
import time
from dataclasses import dataclass, replace
from typing import Any, Callable, Mapping

from .activation import BindingActivationError, activate_verified_binding
from .clients import (
    ALL_QR_CMS_APPS,
    DEFAULT_COOKIE_CLIENT_ID,
    DEFAULT_COOKIE_CMS_APPS,
    DEFAULT_QR_CLIENT_ID,
    Client115,
    Invalid115Client,
    client_by_id,
    client_by_legacy_app,
    clients_for_apps,
)
from .cms_client import CMSTransientError
from .gate_store import DISABLED_PENDING_BIND

CALLBACK_QR = "ep115:qr"
CALLBACK_COOKIE = "ep115:cookie"
CALLBACK_CID = "ep115:cid"
CALLBACK_SKIP = "ep115:skip"
CALLBACK_ACTIVATE = "ep115:activate"
CALLBACK_MENU = "ep115:menu"
CALLBACK_BACK = "ep115:back"
CALLBACK_CLIENT_PREFIX = "ep115:pick:"
CALLBACK_PREFIX = "ep115:"
COOKIE_STATE_ACTION = "ep115_cookie"
CID_STATE_ACTION = "ep115_cid"

_MAIN_MENU_BUTTON = {
    "text": "📦 115 账号 / CID",
    "callback_data": CALLBACK_MENU,
}

_SUCCESS_STATES = {
    "bound",
    "complete",
    "completed",
    "confirmed",
    "done",
    "ok",
    "ready",
    "success",
    "verified",
}
_PENDING_STATES = {
    "",
    "created",
    "new",
    "pending",
    "polling",
    "scanned",
    "waiting",
    "wait",
}
_FAILED_STATES = {
    "cancel",
    "cancelled",
    "canceled",
    "error",
    "expired",
    "failed",
    "invalid",
    "timeout",
}
_SENSITIVE_KEY = re.compile(
    r"(?:auth|cookie|credential|pass(?:word)?|secret|sign|ticket|token)",
    re.IGNORECASE,
)
_REGISTRATION_MEDIA_LOCK = threading.RLock()


class _RegistrationGateMediaApi:
    """Lock one exact TG-created Emby account before credentials are usable."""

    def __init__(self, target: Any, account_gate: Any) -> None:
        self._target = target
        self._account_gate = account_gate
        self.created_id = ""
        self.created_name = ""
        self.original_policy: dict[str, Any] | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target, name)

    def post(self, path: str, *args: Any, **kwargs: Any) -> Any:
        body = kwargs.get("json")
        if (
            self.created_id
            and path == f"/Users/{self.created_id}/Policy"
            and isinstance(body, Mapping)
        ):
            intended = copy.deepcopy(dict(body))
            forced = copy.deepcopy(intended)
            forced["IsDisabled"] = True
            call_kwargs = dict(kwargs)
            call_kwargs["json"] = forced
            response = self._target.post(path, *args, **call_kwargs)
            self.original_policy = intended
            return response

        response = self._target.post(path, *args, **kwargs)
        requested_name = (
            str(body.get("Name") or "").strip()
            if isinstance(body, Mapping)
            else ""
        )
        if (
            path == "/Users/New"
            and requested_name
            and getattr(response, "status_code", 500) in {200, 201}
        ):
            try:
                payload = response.json()
            except Exception:
                payload = None
            if isinstance(payload, Mapping):
                created_id = str(
                    payload.get("Id", payload.get("id")) or ""
                ).strip()
                if re.fullmatch(r"[A-Za-z0-9_-]{1,128}", created_id):
                    self.created_id = created_id
                    self.created_name = requested_name
                    self.original_policy = (
                        self._account_gate.disable_new_user(
                            created_id,
                            requested_name,
                        )
                    )
        return response

    def ensure_closed(self) -> str:
        if not self.created_id or not self.created_name:
            return "not_created"
        setter = getattr(self._account_gate, "set_disabled", None)
        try:
            if callable(setter):
                setter(self.created_id, self.created_name, True)
                return "disabled"
        except Exception:
            pass
        try:
            self._account_gate.disable_new_user(
                self.created_id,
                self.created_name,
            )
            return "disabled"
        except Exception:
            pass
        delete = getattr(self._target, "delete", None)
        if not callable(delete):
            return "unconfirmed"
        try:
            try:
                response = delete(f"/Users/{self.created_id}", timeout=5)
            except TypeError:
                response = delete(f"/Users/{self.created_id}")
            if getattr(response, "status_code", 500) not in {200, 204, 404}:
                return "unconfirmed"
            try:
                readback = self._target.get(
                    f"/Users/{self.created_id}",
                    timeout=5,
                )
            except TypeError:
                readback = self._target.get(f"/Users/{self.created_id}")
            return (
                "deleted"
                if getattr(readback, "status_code", 500) == 404
                else "unconfirmed"
            )
        except Exception:
            return "unconfirmed"


def binding_choice_markup(*, required: bool = False) -> dict[str, Any]:
    """Return the post-registration Telegram choice keyboard."""

    result = {
        "inline_keyboard": [
            [
                {"text": "📱 扫码绑定/重新登录", "callback_data": CALLBACK_QR},
                {"text": "🍪 填写 Cookie", "callback_data": CALLBACK_COOKIE},
            ],
            [
                {"text": "📎 填写/更新 CID", "callback_data": CALLBACK_CID},
            ],
        ]
    }
    if not required:
        result["inline_keyboard"].append(
            [{"text": "暂时跳过", "callback_data": CALLBACK_SKIP}]
        )
    return result


def qr_wait_markup(*, required: bool = False) -> dict[str, Any]:
    """Return controls kept on the original binding card during QR login."""

    result = {
        "inline_keyboard": [
            [{"text": "🍪 改用 Cookie", "callback_data": CALLBACK_COOKIE}],
            [{"text": "📎 填写/更新 CID", "callback_data": CALLBACK_CID}],
        ]
    }
    if not required:
        result["inline_keyboard"].append(
            [{"text": "暂时跳过", "callback_data": CALLBACK_SKIP}]
        )
    return result


def cookie_wait_markup(*, required: bool = False) -> dict[str, Any]:
    """Return controls shown while waiting for a Cookie message."""

    result = {
        "inline_keyboard": [
            [{"text": "📱 改用扫码/重新登录", "callback_data": CALLBACK_QR}],
            [{"text": "📎 填写/更新 CID", "callback_data": CALLBACK_CID}],
        ]
    }
    if not required:
        result["inline_keyboard"].append(
            [{"text": "暂时跳过", "callback_data": CALLBACK_SKIP}]
        )
    return result


def cid_wait_markup(*, required: bool = False) -> dict[str, Any]:
    """Return controls shown while waiting for a CID message."""

    result = {
        "inline_keyboard": [
            [
                {"text": "📱 扫码绑定/重新登录", "callback_data": CALLBACK_QR},
                {"text": "🍪 填写 Cookie", "callback_data": CALLBACK_COOKIE},
            ],
            [{"text": "返回", "callback_data": CALLBACK_BACK}],
        ]
    }
    if not required:
        result["inline_keyboard"].append(
            [{"text": "暂时跳过", "callback_data": CALLBACK_SKIP}]
        )
    return result


def client_selection_markup(
    mode: str, clients: tuple[Client115, ...], *, required: bool = False
) -> dict[str, Any]:
    """Return a client keyboard whose callbacks contain only short IDs."""

    if mode not in {"q", "c"}:
        raise ValueError("invalid client selection mode")
    rows = [
        [
            {
                "text": client.label,
                "callback_data": (
                    f"{CALLBACK_CLIENT_PREFIX}{mode}:{client.id}"
                ),
            }
        ]
        for client in clients
    ]
    rows.append([{"text": "返回", "callback_data": CALLBACK_BACK}])
    if not required:
        rows.append([{"text": "暂时跳过", "callback_data": CALLBACK_SKIP}])
    return {"inline_keyboard": rows}


def parse_client_callback(value: str) -> tuple[str, str] | None:
    match = re.fullmatch(r"ep115:pick:([qc]):(c\d{2})", value)
    return (match.group(1), match.group(2)) if match else None


def parse_cid_message(value: Any) -> tuple[str, str | None]:
    """Parse a Telegram CID message.

    Returns ``(status, cid)`` where status is ``ok``, ``clear``, or ``invalid``.
    """

    text = str(value or "").strip()
    if text in {"-", "清空", "清除", "none", "null"}:
        return "clear", None
    if not text or len(text) > 128 or any(ord(ch) < 32 for ch in text):
        return "invalid", None
    return "ok", text


def dumps_markup(markup: Mapping[str, Any]) -> str:
    """Serialize Telegram markup explicitly.

    The vendor ``_send`` and ``_edit`` helpers pass form data to requests and
    do not serialize a mapping themselves.  Supplying a dict would result in
    the invalid value ``reply_markup=inline_keyboard``.
    """

    return json.dumps(markup, ensure_ascii=False, separators=(",", ":"))


def normalize_qr_status(result: Any) -> str:
    """Normalize CMS QR polling output to pending/ready/expired/failed."""

    if result is None:
        return "pending"
    if isinstance(result, bool):
        return "ready" if result else "pending"

    status: Any = None
    if isinstance(result, Mapping):
        for key in ("status", "state", "scan_status", "qr_status"):
            if key in result:
                status = result.get(key)
                break
        if status is None:
            if result.get("expired") is True:
                return "expired"
            if result.get("success") is True or result.get("ok") is True:
                return "ready"
            if result.get("error"):
                return "failed"
            return "pending"
    else:
        status = result

    value = str(status or "").strip().lower()
    if value in _SUCCESS_STATES:
        return "ready"
    if value in {"expired", "timeout"}:
        return "expired"
    if value in _FAILED_STATES:
        return "failed"
    if value in _PENDING_STATES:
        return "pending"
    return "pending"


def result_is_success(result: Any) -> bool:
    """Interpret a normalized CMS bind result without exposing its contents."""

    if isinstance(result, bool):
        return result
    if not isinstance(result, Mapping):
        return False
    if "success" in result:
        return result.get("success") is True
    if "ok" in result:
        return result.get("ok") is True
    if result.get("error"):
        return False
    if "status" in result or "state" in result:
        return normalize_qr_status(result) == "ready"
    # CMSClient is expected to raise on HTTP/business failure.  A non-empty
    # account result without an error marker is therefore a successful bind.
    return bool(result)


def extract_qr_image(value: Any) -> bytes | None:
    """Extract PNG/JPEG bytes from common CMSClient QR result shapes."""

    if isinstance(value, bytes):
        return value or None
    if isinstance(value, (bytearray, memoryview)):
        data = bytes(value)
        return data or None
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        if raw.startswith("data:image/") and "," in raw:
            raw = raw.split(",", 1)[1]
        compact = "".join(raw.split())
        # Avoid mistaking a short UID/signature for a base64 encoded image.
        if len(compact) < 64:
            return None
        try:
            decoded = base64.b64decode(compact, validate=True)
        except (ValueError, TypeError):
            return None
        return decoded or None
    if isinstance(value, Mapping):
        for key in (
            "image_bytes",
            "qr_bytes",
            "qrcode_bytes",
            "png_bytes",
            "image_b64",
            "qr_base64",
            "qrcode_base64",
            "image",
            "qrcode",
            "qr_code",
        ):
            if key in value:
                image = extract_qr_image(value.get(key))
                if image:
                    return image
        nested = value.get("data")
        if isinstance(nested, Mapping):
            return extract_qr_image(nested)
    return None


def _public_binding_details(result: Any) -> dict[str, Any]:
    """Strip secrets before retaining bind details in a session store."""

    if not isinstance(result, Mapping):
        return {"status": "bound"}
    details: dict[str, Any] = {}
    for key, value in result.items():
        if _SENSITIVE_KEY.search(str(key)):
            continue
        if isinstance(value, (str, int, float, bool, type(None))):
            details[str(key)] = value
    details.setdefault("status", "bound")
    return details


def _field(value: Any, *names: str, default: Any = None) -> Any:
    if isinstance(value, Mapping):
        for name in names:
            if name in value:
                return value.get(name)
        return default
    for name in names:
        if hasattr(value, name):
            return getattr(value, name)
    return default


@dataclass(frozen=True)
class PendingTelegramBinding:
    tg_user_id: str
    token: str
    emby_id: str
    emby_username: str
    client_key: str
    card_chat_id: str = ""
    card_message_id: int | None = None
    card_ready: bool = False
    activation_required: bool = False


class TelegramMenuError(RuntimeError):
    """Raised when a safe existing-user menu send cannot be completed."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class _PendingRegistry:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._by_tg_user: dict[str, PendingTelegramBinding] = {}

    def put(self, ref: PendingTelegramBinding) -> None:
        with self._lock:
            self._by_tg_user[ref.tg_user_id] = ref

    def get(self, tg_user_id: str) -> PendingTelegramBinding | None:
        with self._lock:
            return self._by_tg_user.get(str(tg_user_id))

    def set_card(
        self,
        tg_user_id: str,
        token: str,
        chat_id: str,
        message_id: int,
        *,
        ready: bool,
    ) -> PendingTelegramBinding | None:
        key = str(tg_user_id)
        if (
            not chat_id
            or not isinstance(message_id, int)
            or isinstance(message_id, bool)
        ):
            return self.get(key)
        with self._lock:
            ref = self._by_tg_user.get(key)
            if ref is None or ref.token != token:
                return None
            updated = replace(
                ref,
                card_chat_id=str(chat_id),
                card_message_id=message_id,
                card_ready=bool(ready),
            )
            self._by_tg_user[key] = updated
            return updated

    def remove(
        self, tg_user_id: str, token: str | None = None
    ) -> PendingTelegramBinding | None:
        key = str(tg_user_id)
        with self._lock:
            ref = self._by_tg_user.get(key)
            if ref is None or (token is not None and ref.token != token):
                return None
            return self._by_tg_user.pop(key, None)


class Telegram115Integration:
    """Install and own the reversible Telegram monkeypatches."""

    def __init__(
        self,
        vendor_module: Any,
        cms_client: Any,
        session_store: Any,
        settings: Any,
        *,
        account_gate: Any | None = None,
        gate_store: Any | None = None,
        admin_module: Any | None = None,
        thread_factory: Callable[..., Any] = threading.Thread,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.vendor = vendor_module
        self.cms = cms_client
        self.sessions = session_store
        self.settings = settings
        from .community_access import account_can_be_enabled
        self.activation_allowed = account_can_be_enabled
        self.account_gate = account_gate
        self.gate_store = gate_store
        # Keep the two Telegram identities explicit.  ``None`` means resolve
        # the administrator service lazily; it must never fall back to the
        # user-bot module.
        self.admin_module = admin_module
        self.thread_factory = thread_factory
        self.clock = clock
        self.sleeper = sleeper

        self._registry = _PendingRegistry()
        self._state_lock = threading.RLock()
        self._qr_lock = threading.RLock()
        self._menu_locks_lock = threading.Lock()
        self._menu_locks: dict[str, threading.RLock] = {}
        self._active_qr_tokens: set[str] = set()
        self._qr_contexts: dict[str, Any] = {}
        self._aborted_qr_tokens: set[str] = set()
        self._installed = False
        self._originals: dict[str, Any] = {}
        self._wrappers: dict[str, Any] = {}

    def install(self) -> "Telegram115Integration":
        """Patch the live vendor module before its lifespan starts."""

        existing = getattr(self.vendor, "_ep115_tg_integration", None)
        if existing is not None:
            return existing
        if self._installed:
            return self

        self._originals = {
            "_do_register": self.vendor._do_register,
            "_do_code_register": self.vendor._do_code_register,
            "_on_callback": self.vendor.UserBot._on_callback,
            "_on_message": self.vendor.UserBot._on_message,
        }
        main_menu = getattr(self.vendor, "_main_menu_keyboard", None)
        if callable(main_menu):
            self._originals["_main_menu_keyboard"] = main_menu

        self._wrappers = {
            "_do_register": self._build_register_wrapper(
                self._originals["_do_register"]
            ),
            "_do_code_register": self._build_register_wrapper(
                self._originals["_do_code_register"]
            ),
            "_on_callback": self._build_callback_wrapper(
                self._originals["_on_callback"]
            ),
            "_on_message": self._build_message_wrapper(
                self._originals["_on_message"]
            ),
        }
        if "_main_menu_keyboard" in self._originals:
            self._wrappers["_main_menu_keyboard"] = (
                self._build_main_menu_wrapper(
                    self._originals["_main_menu_keyboard"]
                )
            )

        self.vendor._do_register = self._wrappers["_do_register"]
        self.vendor._do_code_register = self._wrappers["_do_code_register"]
        self.vendor.UserBot._on_callback = self._wrappers["_on_callback"]
        self.vendor.UserBot._on_message = self._wrappers["_on_message"]
        if "_main_menu_keyboard" in self._wrappers:
            self.vendor._main_menu_keyboard = self._wrappers[
                "_main_menu_keyboard"
            ]
        self.vendor._ep115_tg_integration = self
        self._installed = True
        return self

    def uninstall(self) -> None:
        """Restore vendor functions when they are still owned by this hook."""

        if not self._installed:
            return
        if self.vendor._do_register is self._wrappers.get("_do_register"):
            self.vendor._do_register = self._originals["_do_register"]
        if self.vendor._do_code_register is self._wrappers.get(
            "_do_code_register"
        ):
            self.vendor._do_code_register = self._originals[
                "_do_code_register"
            ]
        if self.vendor.UserBot._on_callback is self._wrappers.get(
            "_on_callback"
        ):
            self.vendor.UserBot._on_callback = self._originals["_on_callback"]
        if self.vendor.UserBot._on_message is self._wrappers.get("_on_message"):
            self.vendor.UserBot._on_message = self._originals["_on_message"]
        if (
            "_main_menu_keyboard" in self._wrappers
            and getattr(self.vendor, "_main_menu_keyboard", None)
            is self._wrappers["_main_menu_keyboard"]
        ):
            self.vendor._main_menu_keyboard = self._originals[
                "_main_menu_keyboard"
            ]
        if getattr(self.vendor, "_ep115_tg_integration", None) is self:
            delattr(self.vendor, "_ep115_tg_integration")
        self._installed = False

    def _build_register_wrapper(self, original: Callable[..., Any]) -> Any:
        @functools.wraps(original)
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            tg_user_id = self._registration_tg_user_id(args, kwargs)
            try:
                before = (
                    self.vendor._get_binding(str(tg_user_id))
                    if tg_user_id
                    else None
                )
            except Exception:
                self._safe_log(
                    "warning",
                    "[EP115-TG] registration_preflight_lookup_failed",
                )
                raise TelegramMenuError("activation_unavailable") from None
            before_emby_id = self._valid_emby_id(
                _field(before, "emby_user_id", default=None)
            )
            capture = None
            if tg_user_id and not before_emby_id:
                self._require_registration_gate()
                capture = _RegistrationGateMediaApi(
                    self.vendor.media_api,
                    self.account_gate,
                )
            try:
                if capture is None:
                    result = original(*args, **kwargs)
                else:
                    result = self._call_required_registration(
                        original,
                        args,
                        kwargs,
                        capture,
                    )
            except Exception:
                if capture is not None:
                    outcome = capture.ensure_closed()
                    self._safe_log(
                        (
                            "warning"
                            if outcome in {"disabled", "deleted", "not_created"}
                            else "critical"
                        ),
                        f"[EP115-TG] vendor_registration_failed_{outcome}",
                    )
                    self._notify_registration_gate_failure(tg_user_id)
                raise
            if tg_user_id:
                try:
                    self._after_registration(
                        tg_user_id,
                        before,
                        capture=capture,
                    )
                except TelegramMenuError:
                    if capture is not None:
                        capture.ensure_closed()
                    self._notify_registration_gate_failure(tg_user_id)
                    raise
                except Exception:
                    self._safe_log(
                        "warning",
                        "[EP115-TG] registration_gate_unexpected_failed",
                    )
                    self._notify_registration_gate_failure(tg_user_id)
                    raise TelegramMenuError("activation_unavailable") from None
            return result

        return wrapped

    def _call_required_registration(
        self,
        original: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: Mapping[str, Any],
        capture: _RegistrationGateMediaApi,
    ) -> Any:
        with _REGISTRATION_MEDIA_LOCK:
            previous = getattr(self.vendor, "media_api", None)
            if previous is not capture._target:
                raise TelegramMenuError("activation_unavailable")
            self.vendor.media_api = capture
            try:
                return original(*args, **dict(kwargs))
            finally:
                self.vendor.media_api = previous

    def _build_callback_wrapper(self, original: Callable[..., Any]) -> Any:
        @functools.wraps(original)
        def wrapped(bot_self: Any, callback_query: Any) -> Any:
            data = ""
            if isinstance(callback_query, Mapping):
                data = str(callback_query.get("data") or "")
            if not data.startswith(CALLBACK_PREFIX):
                return original(bot_self, callback_query)
            context = self._callback_context(callback_query)
            if context is None:
                return self._handle_callback(callback_query)
            _, _, _, _, tg_user_id, callback_id = context
            lock = self._menu_lock(tg_user_id)
            if not lock.acquire(blocking=False):
                self._answer_callback(
                    callback_id, "正在处理，请稍候", alert=True
                )
                return None
            try:
                return self._handle_callback(callback_query)
            finally:
                lock.release()

        return wrapped

    def _build_message_wrapper(self, original: Callable[..., Any]) -> Any:
        @functools.wraps(original)
        def wrapped(bot_self: Any, message: Any) -> Any:
            state_info = self._input_state_for_message(message)
            if state_info is None:
                return original(bot_self, message)
            tg_user_id, state = state_info
            action = str(state.get("action") or "")
            with self._menu_lock(tg_user_id):
                if action == COOKIE_STATE_ACTION:
                    self._handle_cookie_message(message, tg_user_id, state)
                elif action == CID_STATE_ACTION:
                    self._handle_cid_message(message, tg_user_id, state)
            return None

        return wrapped

    def _build_main_menu_wrapper(
        self, original: Callable[..., Any]
    ) -> Any:
        @functools.wraps(original)
        def wrapped(*args: Any, **kwargs: Any) -> Any:
            result = original(*args, **kwargs)
            binding = args[0] if args else kwargs.get("binding")
            if not self._valid_emby_id(
                _field(binding, "emby_user_id", default=None)
            ):
                return result
            # Homepage entry is owned by vendor/bot portal settings; only append
            # the 115 binding action here.
            try:
                return self._append_main_menu_button(result)
            except Exception:
                return result

        return wrapped

    @staticmethod
    def _registration_tg_user_id(
        args: tuple[Any, ...], kwargs: Mapping[str, Any]
    ) -> str:
        value = kwargs.get("tg_user_id")
        if value is None and len(args) > 1:
            value = args[1]
        return str(value) if value is not None else ""

    def _after_registration(
        self,
        tg_user_id: str,
        before: Mapping[str, Any] | None,
        *,
        capture: _RegistrationGateMediaApi | None = None,
    ) -> None:
        try:
            after = self.vendor._get_binding(str(tg_user_id))
        except Exception:
            self._safe_log(
                "warning", "[EP115-TG] registration_binding_lookup_failed"
            )
            raise TelegramMenuError("activation_unavailable") from None
        if after is None:
            if capture is not None and capture.created_id:
                raise TelegramMenuError("activation_unavailable")
            return
        emby_id = self._valid_emby_id(
            _field(after, "emby_user_id", default=None)
        )
        if not emby_id:
            raise TelegramMenuError("emby_verification_failed")
        before_id = str(_field(before, "emby_user_id", default="") or "")
        if emby_id == before_id:
            return
        if (
            capture is not None
            and capture.created_id
            and emby_id != capture.created_id
        ):
            raise TelegramMenuError("emby_verification_failed")
        self.send_binding_menu_for_new_user(
            tg_user_id,
            emby_id,
            original_policy=(
                capture.original_policy if capture is not None else None
            ),
        )
        # Registration is already complete and the user menu has been
        # delivered. Admin notification is intentionally best-effort so a
        # stale admin chat cannot roll back a valid user registration.
        self._notify_admin_registration_success(
            tg_user_id,
            after,
            emby_id,
        )

    def _notify_admin_registration_success(
        self,
        tg_user_id: str,
        binding: Any,
        emby_id: str,
    ) -> bool:
        """Notify configured admins after a gated TG registration succeeds."""

        username = str(
            _field(binding, "emby_username", "username", default="") or ""
        )
        try:
            from .admin_notification import notify_admin_registration

            return bool(
                notify_admin_registration(
                    channel="tg",
                    username=username,
                    emby_id=emby_id,
                    tg_user_id=tg_user_id,
                    module=self.admin_module,
                )
            )
        except Exception:
            self._safe_log(
                "warning",
                "[EP115-TG] registration_admin_notify_failed",
            )
            return False

    def _require_registration_gate(self) -> None:
        """Reject registration before vendor account creation if gating is absent."""

        required = (
            (self.account_gate, "disable_new_user"),
            (self.account_gate, "set_disabled"),
            (self.gate_store, "create_pending"),
            (self.gate_store, "get_by_emby_id"),
            (self.sessions, "issue"),
            (getattr(self.vendor, "media_api", None), "get"),
            (getattr(self.vendor, "media_api", None), "post"),
            (getattr(self.vendor, "media_api", None), "delete"),
        )
        if any(not callable(getattr(owner, name, None)) for owner, name in required):
            self._safe_log("warning", "[EP115-TG] required_gate_unavailable")
            raise TelegramMenuError("activation_unavailable")
        try:
            self.gate_store.get_by_emby_id("ep115-tg-preflight")
        except Exception:
            self._safe_log("warning", "[EP115-TG] required_gate_unavailable")
            raise TelegramMenuError("activation_unavailable") from None

    def _notify_registration_gate_failure(self, tg_user_id: str) -> None:
        """Correct any earlier vendor success message with a fail-closed notice."""

        self._send_text(
            str(tg_user_id),
            "❌ <b>注册未完成</b>\n\n"
            "115 必绑门禁初始化失败，账号不能进入使用流程。"
            "如账号已经创建，也应保持禁用；请联系管理员处理。",
            None,
        )

    def _compensate_required_gate_failure(
        self, emby_id: str, username: str
    ) -> bool:
        """Best-effort safety net when post-registration gate setup fails."""

        setter = getattr(self.account_gate, "set_disabled", None)
        try:
            if callable(setter):
                setter(emby_id, username, True)
                return True
            disable = getattr(self.account_gate, "disable_new_user", None)
            if callable(disable):
                disable(emby_id, username)
                return True
        except Exception:
            self._safe_log(
                "warning", "[EP115-TG] required_gate_compensation_failed"
            )
        return False

    def _cancel_registration_session(self, token: str, client_key: str) -> None:
        if not token or not client_key:
            return
        try:
            self.sessions.cancel(token, client_key)
        except Exception:
            self._safe_log(
                "warning", "[EP115-TG] registration_session_cleanup_failed"
            )

    def send_binding_menu_for_new_user(
        self,
        tg_user_id: str,
        expected_emby_id: str,
        *,
        original_policy: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Lock a newly created account before exposing required controls."""

        tg_user_id = str(tg_user_id)
        expected_emby_id = str(expected_emby_id)
        with self._menu_lock(tg_user_id):
            binding = self._binding_for(tg_user_id)
            username = str(_field(binding, "emby_username", default="") or "")
            if not username or not self._verify_emby_user(expected_emby_id):
                raise TelegramMenuError("emby_verification_failed")
            if self.account_gate is None or self.gate_store is None:
                raise TelegramMenuError("activation_unavailable")
            token = ""
            client_key = ""
            try:
                if original_policy is None:
                    locked_policy = self.account_gate.disable_new_user(
                        expected_emby_id,
                        username,
                    )
                else:
                    self.account_gate.set_disabled(
                        expected_emby_id,
                        username,
                        True,
                    )
                    locked_policy = copy.deepcopy(dict(original_policy))
                client_key = self._client_key(tg_user_id)
                token = self.sessions.issue(
                    expected_emby_id,
                    username,
                    client_key,
                    original_policy=locked_policy,
                    activation_required=True,
                )
                self.gate_store.create_pending(
                    expected_emby_id,
                    username,
                    "tg",
                    tg_user_id,
                    token,
                    client_key,
                    original_policy=locked_policy,
                )
            except Exception:
                self._cancel_registration_session(str(token), client_key)
                self._compensate_required_gate_failure(
                    expected_emby_id, username
                )
                self._safe_log("warning", "[EP115-TG] required_gate_failed")
                raise TelegramMenuError("activation_unavailable") from None
            ref = PendingTelegramBinding(
                tg_user_id=tg_user_id,
                token=str(token),
                emby_id=expected_emby_id,
                emby_username=username,
                client_key=client_key,
                activation_required=True,
            )
            self._hydrate_session_cid_from_cms(ref)
            self._registry.put(ref)
            result = self._send_text(
                tg_user_id,
                "📦 <b>账号已创建并安全锁定</b>\n\n"
                "完成 115 绑定后才能使用 Emby。请选择扫码或 Cookie，不能跳过。",
                binding_choice_markup(required=True),
            )
            message_id = self._telegram_message_id(result)
            if not self._telegram_ok_true(result) or message_id is None:
                self._rollback_fresh_menu(ref)
                raise TelegramMenuError("telegram_send_failed")
            self._registry.set_card(
                tg_user_id, ref.token, tg_user_id, message_id, ready=True
            )
            return self._menu_send_response(tg_user_id, expected_emby_id, result)

    def send_binding_menu_for_existing_user(
        self, tg_user_id: str, expected_emby_id: str
    ) -> dict[str, Any]:
        """Send the real menu for an already-bound TG/Emby mapping.

        This method intentionally performs no CMS operation and only uses the
        in-process session store and pending registry owned by this instance.
        """

        tg_user_id = str(tg_user_id)
        expected_emby_id = str(expected_emby_id)
        with self._menu_lock(tg_user_id):
            ref = self._prepare_binding_menu_for_existing_user_locked(
                tg_user_id, expected_emby_id
            )
            # Publish the server-side reference before Telegram can expose
            # clickable buttons.  A failed send rolls the fresh session back.
            self._registry.put(ref)
            result = self._send_text(
                tg_user_id,
                self._binding_menu_text(ref),
                self._required_markup(ref, binding_choice_markup),
            )
            message_id = self._telegram_message_id(result)
            if not self._telegram_ok_true(result) or message_id is None:
                self._rollback_fresh_menu(ref)
                raise TelegramMenuError("telegram_send_failed")
            self._registry.set_card(
                tg_user_id,
                ref.token,
                tg_user_id,
                message_id,
                ready=True,
            )
            return self._menu_send_response(
                tg_user_id, expected_emby_id, result
            )

    def notify_binding_unhealthy(
        self,
        emby_id: Any,
        *,
        subject_id: Any = None,
        chat_id: Any = None,
        username: Any = None,
    ) -> bool:
        """Tell the mapped private TG user that their 115 login is invalid.

        The gate reconciler can call this after a durable health transition.
        A notification is sent only after the target Telegram ID is proven to
        map to the exact Emby account, so a stale gate subject cannot result in
        a broadcast or a message to another user.
        """

        expected_emby_id = self._valid_emby_id(emby_id)
        if not expected_emby_id:
            self._safe_log(
                "warning", "[EP115-TG] unhealthy_notify_invalid_emby_id"
            )
            return False

        tg_user_id = self._resolve_unhealthy_notify_target(
            expected_emby_id,
            subject_id=subject_id,
            chat_id=chat_id,
        )
        if not tg_user_id:
            self._safe_log(
                "warning", "[EP115-TG] unhealthy_notify_mapping_unavailable"
            )
            return False

        # Usernames come from Emby and are not trusted HTML. Keep the
        # notification generic rather than interpolating raw user input.
        message = (
            "⚠️ <b>115 账号登录已失效</b>\n\n"
            "你在 CMS 绑定的 115 登录凭证经复核已失效。"
            "\n请点击下方按钮重新绑定 115，以恢复相关媒体访问。"
        )
        markup = {
            "inline_keyboard": [
                [
                    {
                        "text": "📱 重新绑定 115",
                        "callback_data": CALLBACK_MENU,
                    }
                ]
            ]
        }

        for attempt in range(3):
            result = self._send_text(tg_user_id, message, markup)
            if self._telegram_ok_true(result):
                return True
            if attempt < 2:
                self._safe_log(
                    "warning", "[EP115-TG] unhealthy_notify_retry"
                )
                try:
                    self.sleeper(0.5 * (attempt + 1))
                except Exception:
                    self._safe_log(
                        "warning", "[EP115-TG] unhealthy_notify_sleep_failed"
                    )

        self._safe_log("warning", "[EP115-TG] unhealthy_notify_failed")
        return False

    def _prepare_binding_menu_for_existing_user_locked(
        self,
        tg_user_id: str,
        expected_emby_id: str,
        *,
        card_chat_id: str = "",
        card_message_id: int | None = None,
    ) -> PendingTelegramBinding:
        binding = self._binding_for(tg_user_id)
        current_emby_id = self._valid_emby_id(
            _field(binding, "emby_user_id", default=None)
        )
        if current_emby_id != expected_emby_id:
            raise TelegramMenuError("binding_mismatch")
        if not self._verify_emby_user(expected_emby_id):
            raise TelegramMenuError("emby_verification_failed")

        username = str(_field(binding, "emby_username", default="") or "")
        if not username:
            raise TelegramMenuError("emby_username_unavailable")

        old_ref = self._registry.get(tg_user_id)
        if old_ref is not None:
            old_snapshot = self._session_snapshot(old_ref)
            if old_snapshot is None:
                # Expired/purged in-memory sessions must not leave a registry
                # tombstone that blocks every future menu attempt.
                self._abort_qr(old_ref)
                self._registry.remove(tg_user_id, old_ref.token)
                self._clear_cookie_state_if_owned(old_ref)
                self._clear_cid_state_if_owned(old_ref)
                old_ref = None
        if old_ref is not None:
            old_state = str(
                _field(
                    old_snapshot,
                    "status",
                    "state",
                    default="",
                )
                or ""
            ).lower()
            if old_state == "binding":
                raise TelegramMenuError("binding_in_progress")
            if old_state in {
                "bound",
                "cancelled",
                "canceled",
                "complete",
                "completed",
                "expired",
                "used",
            }:
                self._registry.remove(tg_user_id, old_ref.token)
            else:
                if not self._abort_qr(old_ref):
                    raise TelegramMenuError("binding_in_progress")
                if not self._cancel(old_ref):
                    raise TelegramMenuError("binding_in_progress")

        client_key = self._client_key(tg_user_id)
        from .control_routes import _gate_session_context
        activation_required, repair_requires_enable, original_policy = _gate_session_context(
            self.gate_store, expected_emby_id, activation_allowed=self.activation_allowed)
        try:
            token = self.sessions.issue(
                expected_emby_id,
                username,
                client_key,
                original_policy=original_policy,
                activation_required=activation_required,
                repair_requires_enable=repair_requires_enable,
            )
        except Exception:
            self._safe_log("warning", "[EP115-TG] session_issue_failed")
            raise TelegramMenuError("session_unavailable") from None
        if not token:
            raise TelegramMenuError("session_unavailable")

        ref = PendingTelegramBinding(
            tg_user_id=tg_user_id,
            token=str(token),
            emby_id=expected_emby_id,
            emby_username=username,
            client_key=client_key,
            card_chat_id=str(card_chat_id or ""),
            card_message_id=(
                card_message_id
                if isinstance(card_message_id, int)
                and not isinstance(card_message_id, bool)
                else None
            ),
            card_ready=False,
            activation_required=activation_required,
        )
        self._hydrate_session_cid_from_cms(ref)
        return ref

    def _binding_menu_text(self, ref: PendingTelegramBinding | None = None) -> str:
        base = (
            "📦 <b>绑定 115 账号</b>\n\n"
            "请选择扫码登录、填写 Cookie，或填写/更新 CID。\n"
            "CID 用于转存播放；可先绑定 115，再补填 CID。"
        )
        if ref is None:
            return base
        cid = self._session_cid(ref)
        if cid:
            return base + f"\n\n当前 CID：<code>{html.escape(str(cid))}</code>"
        return base + "\n\n当前 CID：未填写（必须填写，否则无法转存播放）"

    def _binding_required(self, ref: PendingTelegramBinding) -> bool:
        if ref.activation_required:
            return True
        snapshot = self._session_snapshot(ref)
        if bool(_field(snapshot, "activation_required", default=False)):
            return True
        if self.gate_store is None:
            return False
        try:
            record = self.gate_store.get_by_emby_id(ref.emby_id)
        except Exception:
            self._safe_log("warning", "[EP115-TG] gate_lookup_failed")
            return True
        return bool(
            record is not None
            and getattr(record, "state", None)
            in {
                DISABLED_PENDING_BIND,
                "cms_bound_pending_activation",
                "activation_failed",
            }
        )

    def _required_markup(
        self,
        ref: PendingTelegramBinding,
        builder: Callable[..., dict[str, Any]],
        *args: Any,
    ) -> dict[str, Any]:
        return builder(*args, required=self._binding_required(ref))

    def _menu_send_response(
        self, tg_user_id: str, expected_emby_id: str, result: Any
    ) -> dict[str, Any]:
        response: dict[str, Any] = {
            "status": "sent",
            "tg_user_id": tg_user_id,
            "emby_id": expected_emby_id,
        }
        message_id = self._telegram_message_id(result)
        if message_id is not None:
            response["message_id"] = message_id
        return response

    def _send_binding_menu_in_place(
        self,
        tg_user_id: str,
        expected_emby_id: str,
        chat_id: str,
        message_id: int | None,
    ) -> dict[str, Any]:
        if not isinstance(message_id, int) or isinstance(message_id, bool):
            raise TelegramMenuError("message_id_required")

        ref = self._prepare_binding_menu_for_existing_user_locked(
            str(tg_user_id),
            str(expected_emby_id),
            card_chat_id=str(chat_id),
            card_message_id=message_id,
        )
        # The reference must exist before the edited buttons become visible.
        self._registry.put(ref)
        result = self._edit_text(
            chat_id,
            message_id,
            self._binding_menu_text(ref),
            self._required_markup(ref, binding_choice_markup),
        )
        if not self._telegram_ok_true(result):
            self._rollback_fresh_menu(ref)
            raise TelegramMenuError("telegram_edit_failed")
        self._registry.set_card(
            str(tg_user_id),
            ref.token,
            str(chat_id),
            message_id,
            ready=True,
        )
        return self._menu_send_response(
            str(tg_user_id), str(expected_emby_id), result
        )

    def _verify_emby_user(self, emby_id: str) -> bool:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", emby_id):
            return False
        try:
            response = self.vendor.media_api.get(
                f"/Users/{emby_id}", timeout=5
            )
        except Exception:
            return False
        if getattr(response, "status_code", None) != 200:
            return False
        try:
            body = response.json()
        except Exception:
            return False
        returned_id = _field(body, "Id", "id", default=None)
        return returned_id is not None and str(returned_id) == emby_id

    def _handle_callback(self, callback_query: Any) -> None:
        context = self._callback_context(callback_query)
        if context is None:
            return
        data, chat_id, chat_type, message_id, tg_user_id, callback_id = context

        if chat_type != "private" or chat_id != tg_user_id:
            self._answer_callback(
                callback_id, "请在机器人私聊中完成绑定", alert=True
            )
            return
        if not self._callback_allowed(tg_user_id, callback_id, chat_id):
            return

        if data == CALLBACK_MENU:
            lock = self._menu_lock(tg_user_id)
            if not lock.acquire(blocking=False):
                self._answer_callback(
                    callback_id, "正在处理，请稍候", alert=True
                )
                return
            try:
                binding = self._binding_for(tg_user_id)
                emby_id = self._valid_emby_id(
                    _field(binding, "emby_user_id", default=None)
                )
                if not emby_id:
                    self._answer_callback(
                        callback_id, "当前账号未绑定 Emby 用户", alert=True
                    )
                    return
                try:
                    self._send_binding_menu_in_place(
                        tg_user_id,
                        emby_id,
                        chat_id,
                        message_id,
                    )
                except TelegramMenuError as exc:
                    if exc.code == "message_id_required":
                        text = "无法编辑原菜单，请从带消息的私聊中重试"
                    elif exc.code == "binding_in_progress":
                        text = "已有绑定操作正在完成，请稍候"
                    elif exc.code == "telegram_edit_failed":
                        text = "绑定菜单更新失败，请稍后重试"
                    else:
                        text = "绑定菜单发送失败，请稍后重试"
                    self._answer_callback(callback_id, text, alert=True)
                    return
                self._answer_callback(callback_id, "已更新绑定菜单")
            finally:
                lock.release()
            return

        ref = self._registry.get(tg_user_id)
        if ref is None or not self._ref_is_current(ref):
            self._answer_callback(
                callback_id, "绑定会话已过期，请重新注册或联系管理员", alert=True
            )
            return
        if not ref.card_ready:
            self._answer_callback(
                callback_id, "绑定菜单正在准备，请稍后重试", alert=True
            )
            return
        if not self._binding_card_matches(ref, chat_id, message_id):
            self._answer_callback(
                callback_id, "请使用当前的 115 绑定卡片操作", alert=True
            )
            return

        snapshot = self._session_snapshot(ref)
        binding_active = (
            str(_field(snapshot, "status", "state", default="") or "").lower()
            == "binding"
        )

        if data == CALLBACK_QR:
            if binding_active:
                self._answer_callback(
                    callback_id, "已有绑定操作正在完成，请稍候", alert=True
                )
                return
            self._clear_cookie_state_if_owned(ref)
            self._clear_cid_state_if_owned(ref)
            if not self._edit_binding_card(
                ref,
                "📱 <b>选择 115 客户端</b>\n\n"
                "请选择本次扫码登录对应的客户端。",
                self._required_markup(ref, client_selection_markup, "q", self._qr_clients()),
            ):
                self._answer_callback(
                    callback_id, "无法更新原菜单，请稍后重试", alert=True
                )
                return
            self._answer_callback(callback_id, "请选择客户端")
            return

        if data == CALLBACK_COOKIE:
            if binding_active:
                self._answer_callback(
                    callback_id, "扫码绑定正在完成，请稍候", alert=True
                )
                return
            if not self._abort_qr(ref):
                self._answer_callback(
                    callback_id, "扫码绑定正在完成，请稍候", alert=True
                )
                return
            if not self._release_pending_qr_for_switch(ref):
                self._answer_callback(
                    callback_id, "扫码绑定正在完成，请稍候", alert=True
                )
                return
            self._clear_cid_state_if_owned(ref)
            if not self._edit_binding_card(
                ref,
                "🍪 <b>选择 115 客户端</b>\n\n"
                "请选择 Cookie 对应的客户端。",
                self._required_markup(ref, client_selection_markup, "c", self._cookie_clients()),
            ):
                self._answer_callback(
                    callback_id, "无法更新原菜单，请稍后重试", alert=True
                )
                return
            self._answer_callback(callback_id, "请选择客户端")
            return

        selected = parse_client_callback(data)
        if selected is not None:
            mode, client_id = selected
            try:
                client = self._client_for_mode(mode, client_id)
            except Invalid115Client:
                self._answer_callback(
                    callback_id, "不支持的 115 客户端", alert=True
                )
                return
            if binding_active:
                self._answer_callback(
                    callback_id, "已有绑定操作正在完成，请稍候", alert=True
                )
                return
            if mode == "q":
                self._clear_cookie_state_if_owned(ref)
                if not self._claim_qr(ref.token):
                    self._answer_callback(callback_id, "正在等待扫码")
                    return
                if not self._edit_binding_card(
                    ref,
                    "⏳ 正在生成 115 登录二维码，请稍候…",
                    self._required_markup(ref, qr_wait_markup),
                ):
                    self._release_qr(ref.token)
                    self._answer_callback(
                        callback_id,
                        "无法更新原菜单，请稍后重试",
                        alert=True,
                    )
                    return
                self._answer_callback(callback_id, "正在生成二维码")
                try:
                    worker = self.thread_factory(
                        target=self._qr_worker,
                        args=(ref, client.id),
                        daemon=True,
                        name="ep115-qr-binding",
                    )
                    worker.start()
                except Exception:
                    self._release_qr(ref.token)
                    self._notify_retry(
                        ref, "二维码生成失败，请稍后重试。"
                    )
                return

            if not self._abort_qr(ref):
                self._answer_callback(
                    callback_id, "扫码绑定正在完成，请稍候", alert=True
                )
                return
            if not self._release_pending_qr_for_switch(ref):
                self._answer_callback(
                    callback_id, "扫码绑定正在完成，请稍候", alert=True
                )
                return
            if not self._arm_cookie_state(ref, client.id):
                self._answer_callback(
                    callback_id,
                    "Cookie 输入状态初始化失败，请稍后重试",
                    alert=True,
                )
                return
            if not self._edit_binding_card(
                ref,
                "🍪 <b>请发送 115 Cookie</b>\n\n"
                f"客户端：{client.label}\n"
                "你发送的消息会被机器人立即删除；凭据只会提交给本机 CMS，"
                "不会出现在回复或日志中。",
                self._required_markup(ref, cookie_wait_markup),
            ):
                self._clear_cookie_state_if_owned(ref)
                self._answer_callback(
                    callback_id, "无法更新原菜单，请稍后重试", alert=True
                )
                return
            self._answer_callback(callback_id, "请发送 Cookie")
            return

        if data.startswith(CALLBACK_CLIENT_PREFIX):
            self._answer_callback(
                callback_id, "客户端选择无效，请重新操作", alert=True
            )
            return

        if data == CALLBACK_CID:
            if binding_active:
                self._answer_callback(
                    callback_id, "绑定正在完成，请稍候", alert=True
                )
                return
            # CID can be filled while a QR is pending; keep polling alive.
            self._clear_cookie_state_if_owned(ref)
            if not self._arm_cid_state(ref):
                self._answer_callback(
                    callback_id,
                    "CID 输入状态初始化失败，请稍后重试",
                    alert=True,
                )
                return
            current_cid = self._session_cid(ref)
            current_line = (
                f"当前 CID：<code>{html.escape(str(current_cid))}</code>\n"
                if current_cid
                else "当前尚未填写 CID。\n"
            )
            if not self._edit_binding_card(
                ref,
                "📎 <b>填写 115 CID</b>\n\n"
                f"{current_line}"
                "请直接发送 CID 文本；填写即保存。\n"
                "发送 <code>-</code> / <code>清空</code> 可清除 CID。\n"
                "未绑定 115 时会先本地保存，绑定成功后自动写入 CMS。\n"
                "你发送的消息会被机器人立即删除。",
                self._required_markup(ref, cid_wait_markup),
            ):
                self._clear_cid_state_if_owned(ref)
                self._answer_callback(
                    callback_id, "无法更新原菜单，请稍后重试", alert=True
                )
                return
            self._answer_callback(callback_id, "请发送 CID")
            return

        if data == CALLBACK_BACK:
            if binding_active:
                self._answer_callback(
                    callback_id, "绑定正在完成，请稍候", alert=True
                )
                return
            if not self._abort_qr(ref):
                self._answer_callback(
                    callback_id, "绑定正在完成，请稍候", alert=True
                )
                return
            self._release_pending_qr_for_switch(ref)
            self._clear_cookie_state_if_owned(ref)
            self._clear_cid_state_if_owned(ref)
            if self._edit_binding_card(
                ref,
                self._binding_menu_text(ref),
                self._required_markup(ref, binding_choice_markup),
            ):
                self._answer_callback(callback_id, "已返回")
            else:
                self._answer_callback(
                    callback_id, "无法更新原菜单，请稍后重试", alert=True
                )
            return

        if data == CALLBACK_SKIP:
            if self._binding_required(ref):
                self._answer_callback(
                    callback_id,
                    "必须完成 115 绑定后才能使用 Emby，不能跳过",
                    alert=True,
                )
                return
            if binding_active:
                self._answer_callback(
                    callback_id, "绑定正在完成，请稍候", alert=True
                )
                return
            if not self._abort_qr(ref):
                self._answer_callback(
                    callback_id, "绑定正在完成，请稍候", alert=True
                )
                return
            if not self._cancel(ref):
                self._answer_callback(
                    callback_id, "绑定正在完成，请稍候", alert=True
                )
                return
            self._clear_cid_state_if_owned(ref)
            if not self._edit_binding_card(
                ref,
                "✅ 已跳过 115 绑定，Emby 账号仍可正常使用。",
                None,
            ):
                self._answer_callback(
                    callback_id,
                    "已跳过，但原菜单状态更新失败",
                    alert=True,
                )
            else:
                self._answer_callback(callback_id, "已跳过")
            return

        self._answer_callback(callback_id)

    @staticmethod
    def _callback_context(
        callback_query: Any,
    ) -> tuple[str, str, str, int | None, str, str] | None:
        if not isinstance(callback_query, Mapping):
            return None
        message = callback_query.get("message")
        sender = callback_query.get("from")
        if not isinstance(message, Mapping) or not isinstance(sender, Mapping):
            return None
        chat = message.get("chat")
        if not isinstance(chat, Mapping):
            return None
        chat_id = str(chat.get("id") or "")
        tg_user_id = str(sender.get("id") or "")
        if not chat_id or not tg_user_id:
            return None
        message_id = message.get("message_id")
        if not isinstance(message_id, int) or isinstance(message_id, bool):
            message_id = None
        return (
            str(callback_query.get("data") or ""),
            chat_id,
            str(chat.get("type") or ""),
            message_id,
            tg_user_id,
            str(callback_query.get("id") or ""),
        )

    def _callback_allowed(
        self, tg_user_id: str, callback_id: str, chat_id: str
    ) -> bool:
        try:
            rate_check = getattr(self.vendor, "_rate_check", None)
            if callable(rate_check) and not rate_check(tg_user_id, cooldown=1):
                self._answer_callback(callback_id)
                return False

            checker = getattr(self.vendor, "_check_user_restrictions", None)
            if callable(checker):
                result = checker(tg_user_id)
                if not isinstance(result, Mapping) or not result.get("passed"):
                    self._answer_callback(
                        callback_id,
                        "请先完成频道或群组验证",
                        alert=True,
                    )
                    return False
        except Exception:
            self._answer_callback(callback_id, "暂时无法验证账号", alert=True)
            return False
        return True

    def _input_state_for_message(
        self, message: Any
    ) -> tuple[str, Mapping[str, Any]] | None:
        if not isinstance(message, Mapping):
            return None
        sender = message.get("from")
        if not isinstance(sender, Mapping) or sender.get("id") is None:
            return None
        tg_user_id = str(sender.get("id"))
        try:
            state = self.vendor._get_user_state(tg_user_id)
        except Exception:
            return None
        if not isinstance(state, Mapping):
            return None
        action = str(state.get("action") or "")
        if action not in {COOKIE_STATE_ACTION, CID_STATE_ACTION}:
            return None
        return tg_user_id, state

    def _cookie_state_for_message(
        self, message: Any
    ) -> tuple[str, Mapping[str, Any]] | None:
        state_info = self._input_state_for_message(message)
        if state_info is None:
            return None
        tg_user_id, state = state_info
        if state.get("action") != COOKIE_STATE_ACTION:
            return None
        return tg_user_id, state

    def _handle_cookie_message(
        self,
        message: Mapping[str, Any],
        tg_user_id: str,
        state: Mapping[str, Any],
    ) -> None:
        chat = message.get("chat")
        chat = chat if isinstance(chat, Mapping) else {}
        chat_id = str(chat.get("id") or tg_user_id)
        message_id = message.get("message_id")

        # Deletion is intentionally the first external action after recognizing
        # the sensitive-input state.
        delete_result = None
        if chat_id and isinstance(message_id, int):
            delete_result = self._bot_api(
                "deleteMessage",
                {"chat_id": chat_id, "message_id": message_id},
            )
        if not self._telegram_ok_true(delete_result):
            ref = self._registry.get(tg_user_id)
            if ref is not None:
                self._show_cookie_retry(
                    ref,
                    "⚠️ 无法安全删除 Cookie 消息，本次未验证或绑定。"
                    "请先手动删除该消息后重试。",
                    str(state.get("client_id") or ""),
                )
            return
        self._consume_cookie_state(tg_user_id)

        token = str(state.get("token") or "")
        ref = self._registry.get(tg_user_id)
        if ref is None or not token or token != ref.token:
            return

        if str(chat.get("type") or "") != "private" or chat_id != tg_user_id:
            self._show_cookie_retry(
                ref,
                "⚠️ 请只在机器人私聊中发送 Cookie。",
                str(state.get("client_id") or ""),
            )
            return

        if not self._ref_is_current(ref):
            return

        cookie = str(message.get("text") or "").strip()
        if len(cookie) < 8 or len(cookie) > 16384:
            self._show_cookie_retry(
                ref,
                "❌ Cookie 格式无效，请重新发送。",
                str(state.get("client_id") or ""),
            )
            return
        try:
            selected_client = self._client_for_mode(
                "c", str(state.get("client_id") or "")
            )
        except Invalid115Client:
            self._edit_binding_card(
                ref,
                "⚠️ 客户端选择已失效，请重新选择。",
                self._required_markup(
                    ref,
                    client_selection_markup,
                    "c",
                    self._cookie_clients(),
                ),
            )
            return

        if not self._begin_binding(ref, "cookie"):
            self._show_cookie_retry(
                ref,
                "⚠️ 已有绑定操作正在进行，请稍后重试。",
                selected_client.id,
            )
            return

        try:
            result = self.cms.bind_cookie(
                cookie,
                selected_client.cms_app,
                ref.emby_id,
                cid=self._session_cid(ref),
            )
        except Exception:
            result = None
        finally:
            # Do not retain the sensitive input beyond the CMS call.
            cookie = ""

        if result_is_success(result):
            self._complete(ref, result)
            return

        self._fail_binding(ref, "cookie", "Cookie 绑定失败")
        # The Emby account and pending session remain intact so the user can
        # retry without registering again.
        if self._ref_is_current(ref):
            self._show_cookie_retry(
                ref,
                "❌ Cookie 验证或绑定失败，请检查后重新发送。",
                selected_client.id,
            )

    def _handle_cid_message(
        self,
        message: Mapping[str, Any],
        tg_user_id: str,
        state: Mapping[str, Any],
    ) -> None:
        chat = message.get("chat")
        chat = chat if isinstance(chat, Mapping) else {}
        chat_id = str(chat.get("id") or tg_user_id)
        message_id = message.get("message_id")

        # Delete the CID message first so it does not linger in chat history.
        delete_result = None
        if chat_id and isinstance(message_id, int):
            delete_result = self._bot_api(
                "deleteMessage",
                {"chat_id": chat_id, "message_id": message_id},
            )
        if not self._telegram_ok_true(delete_result):
            ref = self._registry.get(tg_user_id)
            if ref is not None:
                self._show_cid_retry(
                    ref,
                    "⚠️ 无法安全删除 CID 消息，本次未保存。"
                    "请先手动删除该消息后重试。",
                )
            return
        self._consume_input_state(tg_user_id)

        token = str(state.get("token") or "")
        ref = self._registry.get(tg_user_id)
        if ref is None or not token or token != ref.token:
            return

        if str(chat.get("type") or "") != "private" or chat_id != tg_user_id:
            self._show_cid_retry(
                ref,
                "⚠️ 请只在机器人私聊中发送 CID。",
            )
            return

        if not self._ref_is_current(ref):
            return

        if self._binding_is_active(ref):
            self._show_cid_retry(
                ref,
                "⚠️ 绑定正在完成，请稍后再填写 CID。",
            )
            return

        status, cid = parse_cid_message(message.get("text"))
        if status == "invalid":
            self._show_cid_retry(
                ref,
                "❌ CID 格式无效，请重新发送。",
            )
            return

        # Always stash on the local binding session first so QR/Cookie completion
        # can pick it up even if CMS is temporarily unavailable.
        if not self._set_session_cid(ref, cid):
            self._show_cid_retry(
                ref,
                "⚠️ CID 本地保存失败，请稍后重试。",
            )
            return

        bound = False
        try:
            status_payload = self.cms.get_binding_status(
                ref.emby_id, check_account=False
            )
            bound = bool(
                isinstance(status_payload, Mapping)
                and status_payload.get("bound")
            )
        except Exception:
            bound = False

        if not bound:
            saved = cid or "已清空"
            self._edit_binding_card(
                ref,
                "📎 <b>CID 已本地保存</b>\n\n"
                f"当前值：<code>{html.escape(str(saved)) if cid else '空'}</code>\n"
                "当前尚未绑定 115；完成扫码/Cookie 绑定后会自动写入 CMS。\n"
                "必须填写 CID，否则无法转存播放。",
                self._required_markup(ref, binding_choice_markup),
            )
            return

        try:
            result = self.cms.update_binding_cid(ref.emby_id, cid)
        except Exception:
            result = None

        if not result_is_success(result) and not isinstance(result, Mapping):
            self._show_cid_retry(
                ref,
                "❌ CID 写入 CMS 失败，已保留本地值；请稍后重试。",
            )
            return

        details = _public_binding_details(result if isinstance(result, Mapping) else {})
        saved_cid = (
            details.get("cid")
            or details.get("sid")
            or cid
        )
        # Keep session aligned with CMS.
        self._set_session_cid(ref, saved_cid if saved_cid else None)
        display = saved_cid or "空"
        self._edit_binding_card(
            ref,
            "✅ <b>CID 已保存</b>\n\n"
            f"当前 CID：<code>{html.escape(str(display))}</code>\n"
            "已同步到 CMS，可继续扫码/Cookie 更新 115 账号。",
            self._required_markup(ref, binding_choice_markup),
        )

    def _qr_worker(self, ref, client_id):
        try:
            delay=self._qr_poll_interval()
            while self._ref_is_current(ref) and not self._qr_aborted(ref.token):
                if self._session_remaining_ttl(ref) <= 0:
                    break
                if self._qr_worker_once(ref,client_id) is not True:
                    return
                self.sleeper(delay)
                delay=min(30.0,delay*2)
            current=self._registry.get(ref.tg_user_id)
            if current and current.token==ref.token and not self._qr_aborted(ref.token):
                self._edit_binding_card(ref, '绑定会话已过期，请重新打开菜单继续。',
                    {'inline_keyboard': [[{'text':'重新打开绑定菜单','callback_data':CALLBACK_MENU}]]})
        finally:
            self._release_qr(ref.token)

    def _qr_worker_once(
        self, ref: PendingTelegramBinding, client_id: str
    ) -> None:
        qr_context: Any = None
        try:
            if not self._ref_is_current(ref):
                return
            if self._qr_aborted(ref.token):
                return
            selected_client = self._client_for_mode("q", client_id)
            qr_context = self.cms.start_qr(
                selected_client.cms_app,
                ttl_seconds=self._session_remaining_ttl(ref),
            )
            # Keep TG aligned with web/CMS console: already-bound users re-login
            # against the existing CMS account instead of creating a new row.
            try:
                get_status = getattr(self.cms, "get_binding_status", None)
                existing = (
                    get_status(ref.emby_id, check_account=False)
                    if callable(get_status)
                    else None
                )
            except Exception:
                existing = None
            if isinstance(existing, dict) and existing.get("bound"):
                bind_id = existing.get("115_bind_id")
                try:
                    if bind_id is not None:
                        qr_context["relogin_bind_id"] = int(bind_id)
                        qr_context["relogin"] = True
                except (TypeError, ValueError):
                    pass
            with self._qr_lock:
                self._qr_contexts[ref.token] = qr_context
            if self._qr_aborted(ref.token):
                return
            if not self._set_qr_session(ref, qr_context):
                self._notify_retry(ref, "绑定会话暂时不可用，请稍后重试。")
                return
            image = extract_qr_image(qr_context)
            if image is None:
                self._fail_binding(ref, "qr", "二维码生成失败")
                self._notify_retry(ref, "二维码生成失败，请稍后重试。")
                return
            relogin = bool(
                isinstance(qr_context, dict) and qr_context.get("relogin")
            )
            if not self._send_photo(
                ref.tg_user_id,
                image,
                (
                    "📱 请使用所选 115 客户端扫码重新登录。\n"
                    "将更新当前已绑定账号，不会新建 CMS 账号。"
                    if relogin
                    else
                    "📱 请使用 115 客户端扫码登录。\n"
                    "二维码有效期内，机器人会自动完成绑定。"
                ),
                None,
            ):
                self._fail_binding(ref, "qr", "二维码发送失败")
                self._notify_retry(ref, "二维码发送失败，请稍后重试。")
                return
            with self._menu_lock(ref.tg_user_id):
                if not self._ref_is_current(ref) or self._qr_aborted(ref.token):
                    return
                self._edit_binding_card(
                    ref,
                    (
                        "📱 <b>115 重新登录二维码已发送</b>\n\n"
                        "请使用所选客户端扫码；完成后会更新当前已绑定账号。"
                        if relogin
                        else
                        "📱 <b>115 登录二维码已发送</b>\n\n"
                        "请使用 115 客户端扫码；完成后机器人会自动绑定。"
                    ),
                    self._required_markup(ref, qr_wait_markup),
                )

            deadline = self.clock() + self._qr_timeout()
            transient_failures = 0
            while self.clock() < deadline:
                if not self._ref_is_current(ref) or self._qr_aborted(ref.token):
                    return
                try:
                    poll_result = self.cms.poll_qr(qr_context)
                except CMSTransientError:
                    transient_failures += 1
                    if self.clock() < deadline:
                        delay = min(
                            30.0,
                            self._qr_poll_interval()
                            * (2 ** (transient_failures - 1)),
                        )
                        self._safe_log(
                            "warning",
                            "[EP115-TG] qr_status_retry "
                            f"attempt={transient_failures} delay={int(delay)}s",
                        )
                        self.sleeper(delay)
                        continue
                    self._fail_binding(ref, "qr", "扫码状态连续查询失败")
                    self._notify_retry(
                        ref, "扫码状态连续查询失败，请重新生成二维码。"
                    )
                    return
                except Exception:
                    self._fail_binding(ref, "qr", "扫码状态查询失败")
                    self._notify_retry(ref, "扫码状态查询失败，请重新尝试。")
                    return
                transient_failures = 0
                status = normalize_qr_status(poll_result)
                if status == "pending":
                    self.sleeper(self._qr_poll_interval())
                    continue
                if status == "ready":
                    with self._qr_lock:
                        if self._qr_aborted(ref.token):
                            return
                        if not self._begin_binding(ref, "qr"):
                            self._notify_retry(
                                ref, "已有绑定操作正在进行，请稍后重试。"
                            )
                            return
                    try:
                        result = self.cms.complete_qr(
                            qr_context,
                            ref.emby_id,
                            cid=self._session_cid(ref),
                        )
                    except Exception:
                        result = None
                    if result_is_success(result):
                        self._complete(ref, result)
                    else:
                        self._fail_binding(ref, "qr", "扫码绑定失败")
                        self._notify_retry(
                            ref, "扫码成功，但账号绑定失败，请重新尝试。"
                        )
                    return
                if status == "expired":
                    self._fail_binding(ref, "qr", "二维码已过期")
                    self._edit_binding_card(ref, "二维码已过期，正在自动刷新…", self._required_markup(ref, qr_wait_markup))
                    return True
                self._fail_binding(ref, "qr", "扫码失败")
                self._notify_retry(ref, "扫码失败，请重新尝试。")
                return

            self._fail_binding(ref, "qr", "二维码已过期")
            return True
        except CMSTransientError:
            self._safe_log("warning", "[EP115-TG] qr_start_transient_retry")
            return True
        except Exception:
            self._fail_binding(ref, "qr", "二维码绑定失败")
            self._notify_retry(ref, "二维码绑定失败，请重新尝试。")
        finally:
            with self._qr_lock:
                self._qr_contexts.pop(ref.token, None)
            if qr_context is not None:
                try:
                    cancel_qr = getattr(self.cms, "cancel_qr", None)
                    if callable(cancel_qr):
                        cancel_qr(qr_context)
                except Exception:
                    pass


    def _complete(self, ref: PendingTelegramBinding, result: Any) -> None:
        from .control_routes import _finish_bound_session, _best_effort_fail_active_binding
        with self._menu_lock(ref.tg_user_id):
            if not self._ref_is_current(ref):
                return
            details = _public_binding_details(result)
            session = None
            try:
                session = self.sessions.get(ref.token, ref.client_key, touch_rate=False)
                finished = _finish_bound_session(
                    store=self.sessions, cms=self.cms, token=ref.token,
                    identity=ref.client_key, session=session, result=details,
                    account_gate=self.account_gate, gate_store=self.gate_store,
                    activation_allowed=self.activation_allowed,
                )
            except Exception as exc:
                self._safe_log('warning', '[EP115-TG] binding_finish_failed ' + type(exc).__name__)
                if session is not None:
                    _best_effort_fail_active_binding(self.sessions, ref.token, ref.client_key, session,
                                                    '绑定完成状态未确认', operation=getattr(session,'operation',None))
                self._clear_cookie_state_if_owned(ref)
                self._clear_cid_state_if_owned(ref)
                self._edit_binding_card(ref,
                    '⚠️ 115 验证已返回，但账号激活/恢复未完成。账号可能被禁用、已到期或服务暂不可用，请检查后重试。',
                    {'inline_keyboard': [[{'text':'重新打开绑定菜单','callback_data':CALLBACK_MENU}]]})
                return
            self._registry.remove(ref.tg_user_id,ref.token)
            self._clear_cookie_state_if_owned(ref)
            self._clear_cid_state_if_owned(ref)
            cid = finished.get('cid') or finished.get('sid')
            line = '\nCID：<code>'+html.escape(str(cid))+'</code>' if cid else '\n提醒：尚未填写 CID，无法转存播放。'
            message = '✅ <b>115 账号绑定成功</b>\n\n'
            message += 'Emby 账号已激活，可以登录使用。' if finished.get('status')=='activated' else '已绑定到对应的 Emby 账号。'
            self._edit_binding_card(ref,message+line,
                {'inline_keyboard': [[{'text':'115 账号 / CID','callback_data':CALLBACK_MENU}]]})

    def _cancel(self, ref: PendingTelegramBinding) -> bool:
        # Final binding claims and cancellation share one lock.  The session
        # store acquires only its own session lock below and never calls back
        # into this integration, so the lock order is always:
        # _qr_lock -> session.lock.
        with self._qr_lock:
            try:
                self.sessions.cancel(ref.token, ref.client_key)
            except Exception:
                self._safe_log("warning", "[EP115-TG] session_cancel_failed")
                return False
            self._registry.remove(ref.tg_user_id, ref.token)
            self._clear_cookie_state_if_owned(ref)
            self._clear_cid_state_if_owned(ref)
            return True

    def _rollback_fresh_menu(self, ref: PendingTelegramBinding) -> None:
        """Remove a just-issued menu session after Telegram rejected it."""

        try:
            self.sessions.cancel(ref.token, ref.client_key)
        except Exception:
            self._safe_log("warning", "[EP115-TG] menu_rollback_failed")
        finally:
            self._registry.remove(ref.tg_user_id, ref.token)
            self._clear_cookie_state_if_owned(ref)
            self._clear_cid_state_if_owned(ref)

    def _ref_is_current(self, ref: PendingTelegramBinding) -> bool:
        current = self._registry.get(ref.tg_user_id)
        if current is None or current.token != ref.token:
            return False
        binding = self._binding_for(ref.tg_user_id)
        current_emby_id = str(
            _field(binding, "emby_user_id", default="") or ""
        )
        if current_emby_id != ref.emby_id:
            return False
        snapshot = self._session_snapshot(ref)
        if snapshot is None:
            return False
        session_emby_id = str(
            _field(
                snapshot,
                "emby_id",
                "emby_user_id",
                default="",
            )
            or ""
        )
        if session_emby_id and session_emby_id != ref.emby_id:
            return False
        if bool(_field(snapshot, "used", "cancelled", "canceled", default=False)):
            return False
        state = str(_field(snapshot, "status", "state", default="") or "").lower()
        if state in {
            "bound",
            "cancelled",
            "canceled",
            "complete",
            "completed",
            "expired",
            "used",
        }:
            return False
        return True

    def _session_snapshot(self, ref: PendingTelegramBinding) -> Any:
        try:
            snapshot = getattr(self.sessions, "snapshot", None)
            if callable(snapshot):
                try:
                    return snapshot(
                        ref.token, ref.client_key, touch_rate=False
                    )
                except TypeError:
                    return snapshot(ref.token, ref.client_key)
            getter = getattr(self.sessions, "get", None)
            if callable(getter):
                try:
                    return getter(
                        ref.token, ref.client_key, touch_rate=False
                    )
                except TypeError:
                    return getter(ref.token, ref.client_key)
        except Exception:
            return None
        return None

    def _session_remaining_ttl(
        self, ref: PendingTelegramBinding
    ) -> float:
        """Return remaining lifetime without mixing monotonic clock domains."""

        remaining_ttl = getattr(self.sessions, "remaining_ttl", None)
        if callable(remaining_ttl):
            try:
                return max(
                    0.0,
                    float(remaining_ttl(ref.token, ref.client_key)),
                )
            except Exception:
                pass

        snapshot = self._session_snapshot(ref)
        remaining = _field(snapshot, "expires_in", default=None)
        try:
            seconds = float(remaining)
        except (TypeError, ValueError):
            seconds = self._qr_timeout()
        return max(0.0, seconds)

    def _set_qr_session(
        self, ref: PendingTelegramBinding, context: Mapping[str, Any]
    ) -> bool:
        setter = getattr(self.sessions, "set_qr", None)
        if not callable(setter):
            return True
        try:
            setter(ref.token, ref.client_key, dict(context))
            return True
        except Exception:
            self._safe_log("warning", "[EP115-TG] session_set_qr_failed")
            return False

    def _binding_is_active(self, ref: PendingTelegramBinding) -> bool:
        snapshot = self._session_snapshot(ref)
        state = str(
            _field(snapshot, "status", "state", default="") or ""
        ).lower()
        return state == "binding"

    def _release_pending_qr_for_switch(
        self, ref: PendingTelegramBinding
    ) -> bool:
        """Release QR polling, but never unlock a final CMS bind request."""

        snapshot = self._session_snapshot(ref)
        state = str(
            _field(snapshot, "status", "state", default="") or ""
        ).lower()
        operation = str(
            _field(snapshot, "operation", default="") or ""
        ).lower()
        if state == "binding":
            return False
        if operation == "qr":
            self._fail_binding(ref, "qr", "已切换到 Cookie")
        return True

    def _begin_binding(
        self, ref: PendingTelegramBinding, operation: str
    ) -> bool:
        begin = getattr(self.sessions, "begin_binding", None)
        if not callable(begin):
            return True
        with self._qr_lock:
            try:
                begin(ref.token, ref.client_key, operation)
                return True
            except Exception:
                self._safe_log("warning", "[EP115-TG] session_begin_failed")
                return False

    def _fail_binding(
        self, ref: PendingTelegramBinding, operation: str, message: str
    ) -> None:
        fail = getattr(self.sessions, "fail_binding", None)
        if not callable(fail):
            return
        try:
            try:
                fail(
                    ref.token,
                    ref.client_key,
                    message,
                    operation=operation,
                )
            except TypeError:
                snapshot = self._session_snapshot(ref)
                current_operation = str(
                    _field(snapshot, "operation", default=operation) or ""
                )
                if current_operation == operation:
                    fail(ref.token, ref.client_key, message)
        except Exception:
            self._safe_log("warning", "[EP115-TG] session_fail_failed")

    def _binding_for(self, tg_user_id: str) -> Any:
        try:
            return self.vendor._get_binding(str(tg_user_id))
        except Exception:
            return None

    @staticmethod
    def _valid_tg_user_id(value: Any) -> str:
        """Return one canonical positive Telegram user ID or an empty string."""

        if isinstance(value, bool) or value is None:
            return ""
        if isinstance(value, int):
            candidate = str(value)
        elif isinstance(value, str):
            candidate = value.strip()
        else:
            return ""
        if not re.fullmatch(r"[1-9][0-9]{0,19}", candidate):
            return ""
        try:
            numeric = int(candidate)
        except (TypeError, ValueError):
            return ""
        if numeric <= 0 or numeric > (2**63 - 1):
            return ""
        return str(numeric)

    def _binding_matches_emby(
        self, tg_user_id: str, expected_emby_id: str
    ) -> bool:
        binding = self._binding_for(tg_user_id)
        current_emby_id = self._valid_emby_id(
            _field(binding, "emby_user_id", default=None)
        )
        return bool(current_emby_id and current_emby_id == expected_emby_id)

    def _resolve_unhealthy_notify_target(
        self,
        expected_emby_id: str,
        *,
        subject_id: Any = None,
        chat_id: Any = None,
    ) -> str:
        """Resolve and verify exactly one private Telegram recipient."""

        supplied: list[str] = []
        for value in (subject_id, chat_id):
            if value is None or (isinstance(value, str) and not value.strip()):
                continue
            normalized = self._valid_tg_user_id(value)
            if not normalized:
                return ""
            supplied.append(normalized)
        if supplied and len(set(supplied)) != 1:
            return ""

        if supplied:
            candidate = supplied[0]
            return (
                candidate
                if self._binding_matches_emby(candidate, expected_emby_id)
                else ""
            )

        lookup = getattr(self.vendor, "_get_binding_by_emby_id", None)
        if not callable(lookup):
            return ""
        try:
            binding = lookup(expected_emby_id)
        except Exception:
            return ""
        candidate = self._valid_tg_user_id(
            _field(
                binding,
                "tg_user_id",
                "telegram_user_id",
                "chat_id",
                default=None,
            )
        )
        if not candidate or not self._binding_matches_emby(
            candidate, expected_emby_id
        ):
            return ""
        return candidate

    @staticmethod
    def _valid_emby_id(value: Any) -> str:
        if value is None or isinstance(value, bool):
            return ""
        emby_id = str(value)
        return (
            emby_id
            if re.fullmatch(r"[A-Za-z0-9_-]{1,128}", emby_id)
            else ""
        )

    def _menu_lock(self, tg_user_id: str) -> threading.RLock:
        key = str(tg_user_id)
        with self._menu_locks_lock:
            lock = self._menu_locks.get(key)
            if lock is None:
                lock = threading.RLock()
                self._menu_locks[key] = lock
            return lock


    def _home_menu_url(self) -> str:
        # Deprecated: homepage is configured via user_bot_portal_url on /bot page.
        return ""

    def _home_menu_button(self) -> dict[str, str]:
        return {}

    def _prepend_home_menu_button(self, menu: Any) -> Any:
        """No-op: avoid duplicating the vendor user-center portal entry."""
        return menu

    def _append_main_menu_button(self, menu: Any) -> Any:
        """Append the 115 binding entry once for valid Emby-bound users."""

        if isinstance(menu, Mapping):
            rows = menu.get("inline_keyboard")
            if not isinstance(rows, (list, tuple)):
                return menu
            updated = dict(menu)
            updated["inline_keyboard"] = self._append_main_menu_button(rows)
            return updated
        button = dict(_MAIN_MENU_BUTTON)
        if isinstance(menu, tuple):
            rows = [tuple(row) if isinstance(row, (list, tuple)) else row for row in menu]
            # already present?
            for row in rows:
                if isinstance(row, (list, tuple)):
                    for item in row:
                        if isinstance(item, Mapping) and item.get("callback_data") == CALLBACK_MENU:
                            return menu
            return tuple(rows + [tuple([button])])
        if isinstance(menu, list):
            for row in menu:
                if isinstance(row, list):
                    for item in row:
                        if isinstance(item, Mapping) and item.get("callback_data") == CALLBACK_MENU:
                            return menu
            cloned = [list(row) if isinstance(row, list) else row for row in menu]
            cloned.append([button])
            return cloned
        return menu

    @staticmethod
    def _home_menu_button_present(rows: Any) -> bool:
        return False

    @staticmethod
    def _binding_card_matches(
        ref: PendingTelegramBinding,
        chat_id: str,
        message_id: int | None,
    ) -> bool:
        return (
            bool(ref.card_chat_id)
            and ref.card_chat_id == str(chat_id)
            and isinstance(message_id, int)
            and not isinstance(message_id, bool)
            and ref.card_message_id == message_id
        )

    def _arm_cookie_state(
        self, ref: PendingTelegramBinding, client_id: str
    ) -> bool:
        try:
            selected_client = self._client_for_mode("c", client_id)
        except Invalid115Client:
            return False
        # Cookie and CID input states share one vendor slot.
        self._clear_cid_state_if_owned(ref)
        state = {
            "action": COOKIE_STATE_ACTION,
            "token": ref.token,
            "client_id": selected_client.id,
        }
        try:
            with self._state_lock:
                self.vendor._set_user_state(ref.tg_user_id, state)
                stored = self.vendor._get_user_state(ref.tg_user_id)
                return (
                    isinstance(stored, Mapping)
                    and stored.get("action") == COOKIE_STATE_ACTION
                    and str(stored.get("token") or "") == ref.token
                    and str(stored.get("client_id") or "")
                    == selected_client.id
                )
        except Exception:
            self._safe_log("warning", "[EP115-TG] state_set_failed")
            return False

    def _arm_cid_state(self, ref: PendingTelegramBinding) -> bool:
        self._clear_cookie_state_if_owned(ref)
        state = {
            "action": CID_STATE_ACTION,
            "token": ref.token,
        }
        try:
            with self._state_lock:
                self.vendor._set_user_state(ref.tg_user_id, state)
                stored = self.vendor._get_user_state(ref.tg_user_id)
                return (
                    isinstance(stored, Mapping)
                    and stored.get("action") == CID_STATE_ACTION
                    and str(stored.get("token") or "") == ref.token
                )
        except Exception:
            self._safe_log("warning", "[EP115-TG] cid_state_set_failed")
            return False

    def _show_cookie_retry(
        self,
        ref: PendingTelegramBinding,
        text: str,
        client_id: str | None = None,
    ) -> bool:
        selected_id = client_id
        if not selected_id:
            try:
                state = self.vendor._get_user_state(ref.tg_user_id)
            except Exception:
                state = None
            selected_id = str(
                _field(state, "client_id", default="") or ""
            )
        try:
            client = self._client_for_mode("c", str(selected_id or ""))
        except Invalid115Client:
            self._clear_cookie_state_if_owned(ref)
            return self._edit_binding_card(
                ref,
                "⚠️ 客户端选择已失效，请重新选择。",
                self._required_markup(
                    ref,
                    client_selection_markup,
                    "c",
                    self._cookie_clients(),
                ),
            )
        if self._arm_cookie_state(ref, client.id):
            return self._edit_binding_card(
                ref,
                text,
                self._required_markup(ref, cookie_wait_markup),
            )
        self._clear_cookie_state_if_owned(ref)
        return self._edit_binding_card(
            ref,
            "⚠️ Cookie 输入状态初始化失败，请重新选择客户端。",
            self._required_markup(ref, binding_choice_markup),
        )

    def _show_cid_retry(
        self,
        ref: PendingTelegramBinding,
        text: str,
    ) -> bool:
        if self._arm_cid_state(ref):
            return self._edit_binding_card(
                ref,
                text,
                self._required_markup(ref, cid_wait_markup),
            )
        self._clear_cid_state_if_owned(ref)
        return self._edit_binding_card(
            ref,
            "⚠️ CID 输入状态初始化失败，请重新打开绑定菜单。",
            self._required_markup(ref, binding_choice_markup),
        )

    def _consume_input_state(self, tg_user_id: str) -> None:
        try:
            with self._state_lock:
                states = getattr(self.vendor, "_user_state", None)
                if isinstance(states, dict):
                    states.pop(str(tg_user_id), None)
        except Exception:
            pass

    def _consume_cookie_state(self, tg_user_id: str) -> None:
        self._consume_input_state(tg_user_id)

    def _clear_state_if_owned(
        self, ref: PendingTelegramBinding, action: str
    ) -> None:
        try:
            with self._state_lock:
                state = self.vendor._get_user_state(ref.tg_user_id)
                if (
                    isinstance(state, Mapping)
                    and state.get("action") == action
                    and str(state.get("token") or "") == ref.token
                ):
                    states = getattr(self.vendor, "_user_state", None)
                    if isinstance(states, dict):
                        states.pop(ref.tg_user_id, None)
        except Exception:
            pass

    def _clear_cookie_state_if_owned(
        self, ref: PendingTelegramBinding
    ) -> None:
        self._clear_state_if_owned(ref, COOKIE_STATE_ACTION)

    def _clear_cid_state_if_owned(
        self, ref: PendingTelegramBinding
    ) -> None:
        self._clear_state_if_owned(ref, CID_STATE_ACTION)

    def _session_cid(self, ref: PendingTelegramBinding) -> str | None:
        try:
            session = self.sessions.get(
                ref.token, ref.client_key, touch_rate=False
            )
        except Exception:
            return None
        value = getattr(session, "sid", None)
        text = str(value or "").strip()
        return text or None

    def _set_session_cid(
        self, ref: PendingTelegramBinding, cid: str | None
    ) -> bool:
        setter = getattr(self.sessions, "set_sid", None)
        if not callable(setter):
            return False
        try:
            setter(ref.token, ref.client_key, cid)
            from .tg_cid_drafts import save
            save(ref.tg_user_id, ref.emby_id, cid)
            return True
        except Exception:
            self._safe_log("warning", "[EP115-TG] session_set_cid_failed")
            return False

    def _hydrate_session_cid_from_cms(self, ref):
        from .tg_cid_drafts import read
        try:
            payload=self.cms.get_binding_status(ref.emby_id,check_account=False)
        except Exception:
            payload=None
        if isinstance(payload, Mapping) and payload.get('bound'):
            self._set_session_cid(ref,payload.get('cid',payload.get('sid')))
            return
        try:
            cid=read(ref.tg_user_id,ref.emby_id)
            if cid:self.sessions.set_sid(ref.token,ref.client_key,cid)
        except Exception:
            self._safe_log('warning','[EP115-TG] cid_draft_load_failed')

    def _claim_qr(self, token: str) -> bool:
        with self._qr_lock:
            self._aborted_qr_tokens.discard(token)
            if token in self._active_qr_tokens:
                return False
            self._active_qr_tokens.add(token)
            return True

    def _release_qr(self, token: str) -> None:
        with self._qr_lock:
            self._active_qr_tokens.discard(token)
            self._aborted_qr_tokens.discard(token)

    def _abort_qr(self, ref: PendingTelegramBinding) -> bool:
        context = None
        with self._qr_lock:
            # QR completion claims the same lock before changing the session
            # to "binding".  Checking under this lock prevents a callback
            # from cancelling the CMS context after final binding has begun.
            if self._binding_is_active(ref):
                return False
            token = ref.token
            if (
                token not in self._active_qr_tokens
                and token not in self._qr_contexts
            ):
                return True
            self._aborted_qr_tokens.add(token)
            context = self._qr_contexts.get(token)
        if context is not None:
            try:
                cancel_qr = getattr(self.cms, "cancel_qr", None)
                if callable(cancel_qr):
                    cancel_qr(context)
            except Exception:
                pass
        return True

    def _qr_aborted(self, token: str) -> bool:
        with self._qr_lock:
            return token in self._aborted_qr_tokens

    def _notify_retry(
        self, ref: PendingTelegramBinding, text: str
    ) -> None:
        with self._menu_lock(ref.tg_user_id):
            if self._ref_is_current(ref):
                self._clear_cid_state_if_owned(ref)
                self._edit_binding_card(
                    ref,
                    f"⚠️ {text}",
                    self._required_markup(ref, binding_choice_markup),
                )

    def _send_text(
        self,
        chat_id: str,
        text: str,
        markup: Mapping[str, Any] | None,
    ) -> Any:
        try:
            serialized = dumps_markup(markup) if markup else None
            return self.vendor._send(str(chat_id), text, serialized)
        except Exception:
            return None

    def _edit_text(
        self,
        chat_id: str,
        message_id: int,
        text: str,
        markup: Mapping[str, Any] | None,
    ) -> Any:
        # The vendor helper falls back to sendMessage when editMessageText
        # fails, which would create the extra card this integration forbids.
        # Call Telegram directly and require an explicit ok:true response.
        return self._bot_api(
            "editMessageText",
            {
                "chat_id": str(chat_id),
                "message_id": message_id,
                "text": text,
                "parse_mode": "HTML",
                "reply_markup": dumps_markup(
                    markup
                    if markup is not None
                    else {"inline_keyboard": []}
                ),
            },
        )

    def _edit_binding_card(
        self,
        ref: PendingTelegramBinding,
        text: str,
        markup: Mapping[str, Any] | None,
    ) -> bool:
        message_id = ref.card_message_id
        if (
            not ref.card_chat_id
            or not isinstance(message_id, int)
            or isinstance(message_id, bool)
        ):
            return False
        return self._telegram_ok_true(
            self._edit_text(
                ref.card_chat_id,
                message_id,
                text,
                markup,
            )
        )

    def _answer_callback(
        self, callback_id: str, text: str = "", *, alert: bool = False
    ) -> Any:
        if not callback_id:
            return None
        data: dict[str, Any] = {"callback_query_id": callback_id}
        if text:
            data["text"] = text
        if alert:
            data["show_alert"] = True
        return self._bot_api("answerCallbackQuery", data)

    def _bot_api(self, method: str, data: Mapping[str, Any]) -> Any:
        try:
            return self.vendor._tg_api(method, dict(data))
        except Exception:
            return None

    @staticmethod
    def _telegram_ok_true(result: Any) -> bool:
        if isinstance(result, Mapping):
            return result.get("ok") is True
        status_code = getattr(result, "status_code", None)
        if status_code != 200:
            return False
        try:
            payload = result.json()
        except Exception:
            return False
        return isinstance(payload, Mapping) and payload.get("ok") is True

    @staticmethod
    def _telegram_message_id(result: Any) -> int | None:
        payload: Any = result
        if not isinstance(payload, Mapping):
            try:
                payload = result.json()
            except Exception:
                return None
        message = payload.get("result")
        message_id = _field(message, "message_id", default=None)
        if isinstance(message_id, int) and not isinstance(message_id, bool):
            return message_id
        return None

    def _send_photo(
        self,
        chat_id: str,
        image: bytes,
        caption: str,
        markup: Mapping[str, Any] | None,
    ) -> bool:
        try:
            token = self.vendor.cfg.get("tg_user_bot_token")
            session = getattr(self.vendor, "_tg_session", None)
            if not token or session is None:
                return False
            mime = (
                "image/png"
                if image.startswith(b"\x89PNG\r\n\x1a\n")
                else "image/jpeg"
            )
            data = {
                "chat_id": str(chat_id),
                "caption": caption,
                "parse_mode": "HTML",
            }
            if markup is not None:
                data["reply_markup"] = dumps_markup(markup)
            files = {"photo": ("115-qrcode.png", image, mime)}
            response = session.post(
                f"https://api.telegram.org/bot{token}/sendPhoto",
                data=data,
                files=files,
                timeout=20,
            )
            return self._telegram_ok_true(response)
        except Exception:
            return False

    def _configured_apps(
        self,
        setting_name: str,
        legacy_names: tuple[str, ...],
        defaults: tuple[str, ...],
    ) -> tuple[str, ...]:
        value = self._setting(setting_name)
        if isinstance(value, (tuple, list)):
            candidates = tuple(str(item) for item in value)
        else:
            candidates = ()
        if not candidates:
            for name in legacy_names:
                legacy = self._setting(name)
                if legacy:
                    candidates = (str(legacy),)
                    break
        if not candidates:
            candidates = defaults
        return tuple(
            client.cms_app
            for client in clients_for_apps(candidates)
        )

    def _qr_clients(self) -> tuple[Client115, ...]:
        apps = self._configured_apps(
            "qr_devices",
            (
                "cms_qr_app",
                "cms_115_qr_app",
                "qr_device_app",
                "cms_115_app",
                "cms_app",
                "default_115_app",
                "device_app",
            ),
            ALL_QR_CMS_APPS,
        )
        clients = clients_for_apps(apps)
        return clients or (client_by_id(DEFAULT_QR_CLIENT_ID),)

    def _cookie_clients(self) -> tuple[Client115, ...]:
        apps = self._configured_apps(
            "cookie_devices",
            (
                "cms_cookie_app",
                "cms_115_cookie_app",
                "cookie_device_app",
            ),
            DEFAULT_COOKIE_CMS_APPS,
        )
        clients = clients_for_apps(apps)
        return clients or (client_by_id(DEFAULT_COOKIE_CLIENT_ID),)

    def _client_for_mode(self, mode: str, client_id: str) -> Client115:
        selected = client_by_id(client_id)
        allowed = self._qr_clients() if mode == "q" else self._cookie_clients()
        if selected not in allowed:
            raise Invalid115Client("unsupported 115 client")
        return selected

    def _cms_qr_app(self) -> str:
        """Compatibility helper for callers outside the callback flow."""

        for name in (
            "cms_qr_app",
            "cms_115_qr_app",
            "qr_device_app",
            "cms_115_app",
            "cms_app",
            "default_115_app",
            "device_app",
        ):
            value = self._setting(name)
            if value:
                try:
                    return client_by_legacy_app(str(value)).cms_app
                except Invalid115Client:
                    continue
        return self._qr_clients()[0].cms_app

    def _cms_cookie_app(self) -> str:
        """Compatibility helper for callers outside the callback flow."""

        for name in (
            "cms_cookie_app",
            "cms_115_cookie_app",
            "cookie_device_app",
        ):
            value = self._setting(name)
            if value:
                try:
                    return client_by_legacy_app(str(value)).cms_app
                except Invalid115Client:
                    continue
        return self._cookie_clients()[0].cms_app

    def _qr_timeout(self) -> float:
        value = self._number_setting(
            ("tg_qr_timeout_seconds", "qr_timeout_seconds"), 600.0
        )
        return min(max(value, 30.0), 900.0)

    def _qr_poll_interval(self) -> float:
        value = self._number_setting(
            ("tg_qr_poll_interval", "qr_poll_interval"), 2.0
        )
        return min(max(value, 0.5), 10.0)

    def _number_setting(
        self, names: tuple[str, ...], default: float
    ) -> float:
        for name in names:
            value = self._setting(name)
            if value is None:
                continue
            try:
                return float(value)
            except (TypeError, ValueError):
                continue
        return default

    def _setting(self, name: str) -> Any:
        if isinstance(self.settings, Mapping):
            return self.settings.get(name)
        return getattr(self.settings, name, None)

    @staticmethod
    def _client_key(tg_user_id: str) -> str:
        return f"tg:{tg_user_id}"

    def _safe_log(self, level: str, message: str) -> None:
        # Messages supplied here are fixed identifiers and never include
        # exception strings, CMS responses, QR data, or cookies.
        logger = getattr(self.vendor, "logger", None)
        method = getattr(logger, level, None)
        if callable(method):
            try:
                method(message)
            except Exception:
                pass


def install_tg_integration(
    cms_client: Any,
    session_store: Any,
    settings: Any,
    *,
    account_gate: Any | None = None,
    gate_store: Any | None = None,
    admin_module: Any | None = None,
    vendor_module: Any | None = None,
    thread_factory: Callable[..., Any] = threading.Thread,
) -> Telegram115Integration:
    """Install TG integration against the imported vendor module."""

    if vendor_module is None:
        from app.services import user_bot_service as vendor_module

    integration = Telegram115Integration(
        vendor_module,
        cms_client,
        session_store,
        settings,
        account_gate=account_gate,
        gate_store=gate_store,
        admin_module=admin_module,
        thread_factory=thread_factory,
    )
    installed = integration.install()
    try:
        from .tg_bind115 import install_bind115

        install_bind115(
            vendor_module,
            cms_client,
            settings,
            integration=installed,
        )
    except Exception:
        import logging

        logging.getLogger(__name__).exception(
            "[EP115-BIND115] install_failed"
        )
    return installed


def install_tg_registration_blocker(
    vendor_module: Any | None = None,
) -> bool:
    """Block TG account creation when the required gate cannot be installed."""

    if vendor_module is None:
        from app.services import user_bot_service as vendor_module

    if getattr(vendor_module, "_ep115_registration_blocked", False):
        return True

    originals: dict[str, Any] = {}
    for name in ("_do_register", "_do_code_register"):
        original = getattr(vendor_module, name, None)
        if not callable(original):
            return False
        originals[name] = original

    def blocked(*args: Any, **kwargs: Any) -> None:
        del kwargs
        chat_id = args[0] if args else None
        send = getattr(vendor_module, "_send", None)
        if chat_id is not None and callable(send):
            try:
                send(
                    chat_id,
                    "❌ 注册服务暂不可用：115 必绑门禁未就绪，请联系管理员。",
                )
            except Exception:
                pass
        return None

    blocked.__ep115_registration_blocker__ = True
    vendor_module._ep115_registration_originals = originals
    vendor_module._do_register = blocked
    vendor_module._do_code_register = blocked
    vendor_module._ep115_registration_blocked = True
    return True


# Short alias for the overlay entrypoint.
install = install_tg_integration
