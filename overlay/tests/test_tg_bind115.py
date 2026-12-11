from __future__ import annotations

import json
import unittest
from types import SimpleNamespace

from overlay.tg_bind115 import (
    CALLBACK_OPEN,
    CALLBACK_QR,
    CALLBACK_QR_CANCEL,
    CALLBACK_STATUS,
    CALLBACK_UNBIND,
    CALLBACK_UNBIND_NO,
    CALLBACK_UNBIND_YES,
    PRIVATE_ONLY_TEXT,
    install_bind115,
)

PNG = b"\x89PNG\r\n\x1a\n" + b"0" * 32


class FakeResponse:
    status_code = 200

    def __init__(self, payload):
        self._payload = payload

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, vendor):
        self.vendor = vendor
        self.posts = []

    def post(self, url, data=None, files=None, timeout=None):
        self.posts.append({"url": url, "data": data, "files": files})
        return FakeResponse(
            {"ok": True, "result": {"message_id": self.vendor.next_id()}}
        )


class FakeVendor:
    def __init__(self):
        self.cfg = {
            "tg_user_bot_token": "123:test-token",
            "user_bot_portal_url": "https://ep.example.test",
        }
        self.bindings = {}
        self.api_calls = []
        self.messages = []
        self.commands = [
            {"command": "start", "description": "开始使用"},
            {"command": "bind", "description": "绑定 Emby 账号"},
        ]
        self._counter = 100
        self._tg_session = FakeSession(self)
        self.UserBot = type("UserBot", (), {})
        self.UserBot._on_message = lambda bot, message: None
        self.UserBot._on_callback = lambda bot, query: None
        def set_commands(bot_self=None):
            self._fake_set_commands()

        self.UserBot._set_commands = set_commands
        self._main_menu_keyboard = lambda binding=None: {
            "inline_keyboard": [
                [{"text": "📺 个人中心", "callback_data": "menu:profile"}]
            ]
        }

    def next_id(self):
        self._counter += 1
        return self._counter

    def _get_binding(self, tg_user_id):
        return self.bindings.get(str(tg_user_id))

    def _send(self, chat_id, text, reply_markup=None):
        self.api_calls.append(
            ("_send", {"chat_id": chat_id, "text": text})
        )
        return {"ok": True, "result": {"message_id": self.next_id()}}

    def _fake_set_commands(self, bot_self=None):
        self._tg_api(
            "setMyCommands",
            {
                "commands": [
                    {"command": "start", "description": "开始使用"},
                    {"command": "bind", "description": "绑定 Emby 账号"},
                ]
            },
        )

    def _tg_api(self, method, data=None, token=None):
        data = dict(data or {})
        self.api_calls.append((method, data))
        if method == "getMyCommands":
            return {"ok": True, "result": [dict(c) for c in self.commands]}
        if method == "setMyCommands":
            self.commands = [dict(c) for c in data.get("commands", [])]
            return {"ok": True, "result": True}
        if method in {"sendMessage", "editMessageText"}:
            self.messages.append(
                {
                    "method": method,
                    "chat_id": data.get("chat_id"),
                    "text": data.get("text", ""),
                    "reply_markup": data.get("reply_markup"),
                }
            )
            return {"ok": True, "result": {"message_id": self.next_id()}}
        return {"ok": True, "result": True}


class FakeCMS:
    def __init__(self, status=None, poll_results=None):
        self.status = status or {
            "bound": False,
            "115_user_name": None,
            "client_label": None,
            "account_ok": None,
            "account_status": "unbound",
        }
        self.poll_results = list(poll_results or ["ready"])
        self.start_calls = []
        self.poll_calls = 0
        self.complete_calls = []
        self.cancel_calls = []
        self.unbind_calls = []
        self.status_calls = 0
        self.settings = SimpleNamespace(
            qr_devices=["alipaymini"], session_ttl_seconds=120
        )

    def start_qr(self, app, ttl_seconds=None):
        self.start_calls.append({"app": app, "ttl": ttl_seconds})
        return {
            "image_bytes": PNG,
            "app": app,
            "uid": "u",
            "time": "t",
            "sign": "s",
        }

    def poll_qr(self, context):
        self.poll_calls += 1
        if len(self.poll_results) > 1:
            return {"status": self.poll_results.pop(0)}
        return {"status": self.poll_results[0]}

    def complete_qr(self, context, emby_id, cid=None):
        self.complete_calls.append(emby_id)
        return {
            "verified": True,
            "bind_id": 7,
            "user_id": "u",
            "username": "115***user",
        }

    def cancel_qr(self, context):
        self.cancel_calls.append(context)

    def get_binding_status(self, emby_id, check_account=True):
        self.status_calls += 1
        return dict(self.status)

    def unbind_115(self, emby_id):
        self.unbind_calls.append(emby_id)
        self.status = {
            "bound": False,
            "115_user_name": None,
            "client_label": None,
            "account_ok": None,
            "account_status": "unbound",
        }
        return {"unbound": True, "verified": True}


class InlineThread:
    def __init__(self, target=None, args=(), daemon=None, **kwargs):
        self.target = target
        self.args = args

    def start(self):
        self.target(*self.args)


class FakeClock:
    def __init__(self, step=30.0):
        self.now = 0.0
        self.step = step

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += max(self.step, seconds)


class CMSTransientError(Exception):
    pass


class FlakyCMS(FakeCMS):
    def __init__(self):
        super().__init__(poll_results=["ready"])
        self.raised = False

    def poll_qr(self, context):
        self.poll_calls += 1
        if not self.raised:
            self.raised = True
            raise CMSTransientError("temporary")
        return {"status": "ready"}


def settings(ttl=120):
    return SimpleNamespace(
        session_ttl_seconds=ttl, request_timeout_seconds=5
    )


def message(text="/bind115", chat_type="private", tg=42, chat_id=42):
    return {
        "message_id": 1,
        "text": text,
        "chat": {"id": chat_id, "type": chat_type},
        "from": {"id": tg},
    }


def callback(data, chat_type="private", tg=42, chat_id=42, mid=77):
    return {
        "id": "cb-1",
        "data": data,
        "from": {"id": tg},
        "message": {
            "message_id": mid,
            "chat": {"id": chat_id, "type": chat_type},
        },
    }


class Bind115Tests(unittest.TestCase):
    def build(self, cms=None, clock=None, sleeper=None):
        vendor = FakeVendor()
        cms = cms or FakeCMS()
        service = install_bind115(
            vendor,
            cms,
            settings(),
            thread_factory=InlineThread,
            clock=clock or (lambda: 0.0),
            sleeper=sleeper or (lambda seconds: None),
        )
        return vendor, cms, service

    def bind_emby(self, vendor, tg=42, emby="emby-1", name="alice"):
        vendor.bindings[str(tg)] = {
            "emby_user_id": emby,
            "emby_username": name,
        }

    def bound_status(self):
        return {
            "bound": True,
            "115_user_name": "115***user",
            "client_label": "115生活_支付宝小程序",
            "account_ok": True,
            "account_status": "ok",
        }

    def test_group_command_replies_private_only(self):
        vendor, cms, _ = self.build()
        vendor.UserBot._on_message(None, message(chat_type="group", chat_id=-9))
        self.assertEqual(vendor.messages[-1]["text"], PRIVATE_ONLY_TEXT)
        self.assertEqual(cms.start_calls, [])

    def test_private_command_requires_emby_binding(self):
        vendor, cms, _ = self.build()
        vendor.UserBot._on_message(None, message())
        self.assertIn("先发送 /bind", vendor.messages[-1]["text"])
        self.assertEqual(cms.status_calls, 0)

    def test_menu_and_commands_include_bind115(self):
        vendor, cms, _ = self.build()
        self.bind_emby(vendor)
        cms.status = self.bound_status()
        menu = vendor._main_menu_keyboard(None)
        callbacks = [
            button.get("callback_data")
            for row in menu["inline_keyboard"]
            for button in row
        ]
        self.assertIn(CALLBACK_OPEN, callbacks)
        vendor.UserBot._set_commands(None)
        self.assertIn(
            "bind115", [item["command"] for item in vendor.commands]
        )

        vendor.UserBot._on_message(None, message())
        text = vendor.messages[-1]["text"]
        self.assertIn("已绑定", text)
        raw_markup = vendor.messages[-1]["reply_markup"]
        markup = (
            json.loads(raw_markup)
            if isinstance(raw_markup, str)
            else raw_markup
        )
        labels = [
            button["text"]
            for row in markup["inline_keyboard"]
            for button in row
        ]
        self.assertIn("🔄 刷新状态", labels)
        self.assertIn("🗑 解绑 115", labels)
        self.assertIn("🧩 网页版绑定", labels)

    def test_qr_success_sends_photo_and_binds(self):
        cms = FakeCMS(poll_results=["pending", "ready"])
        vendor, cms, service = self.build(cms=cms)
        self.bind_emby(vendor)
        cms.status = self.bound_status()
        vendor.UserBot._on_callback(None, callback(CALLBACK_QR))
        self.assertEqual(len(vendor._tg_session.posts), 1)
        photo = vendor._tg_session.posts[0]
        self.assertTrue(photo["url"].endswith("/sendPhoto"))
        self.assertEqual(cms.complete_calls, ["emby-1"])
        self.assertTrue(
            any("115 绑定成功" in m["text"] for m in vendor.messages)
        )
        self.assertEqual(service._states, {})

    def test_qr_timeout_cancels_and_cleans_state(self):
        clock = FakeClock(step=40.0)
        cms = FakeCMS(poll_results=["pending"])
        vendor, cms, service = self.build(
            cms=cms, clock=clock, sleeper=clock.sleep
        )
        self.bind_emby(vendor)
        cms.status = self.bound_status()
        vendor.UserBot._on_callback(None, callback(CALLBACK_QR))
        self.assertEqual(len(cms.cancel_calls), 1)
        self.assertTrue(
            any("二维码已过期" in m["text"] for m in vendor.messages)
        )
        self.assertEqual(service._states, {})

    def test_qr_cancel_cancels_and_cleans_state(self):
        cms = FakeCMS(poll_results=["pending"])
        vendor, cms, service = self.build(cms=cms)
        self.bind_emby(vendor)
        cms.status = self.bound_status()

        def cancel_on_sleep(seconds):
            vendor.UserBot._on_callback(
                None, callback(CALLBACK_QR_CANCEL)
            )

        vendor, cms, service = self.build(
            cms=cms, sleeper=cancel_on_sleep
        )
        self.bind_emby(vendor)
        cms.status = self.bound_status()
        vendor.UserBot._on_callback(None, callback(CALLBACK_QR))
        self.assertEqual(len(cms.cancel_calls), 1)
        self.assertEqual(service._states, {})
        self.assertTrue(
            any("已取消扫码" in m["text"] for m in vendor.messages)
        )

    def test_group_callback_replies_private_only(self):
        vendor, cms, service = self.build()
        self.bind_emby(vendor)
        cms.status = self.bound_status()
        vendor.UserBot._on_callback(
            None, callback(CALLBACK_OPEN, chat_type="group", chat_id=-9)
        )
        answer = [
            data
            for method, data in vendor.api_calls
            if method == "answerCallbackQuery"
        ][-1]
        self.assertEqual(answer["text"], PRIVATE_ONLY_TEXT)
        self.assertTrue(answer["show_alert"])
        self.assertEqual(vendor.messages[-1]["text"], PRIVATE_ONLY_TEXT)
        self.assertEqual(vendor._tg_session.posts, [])

    def test_unbind_requires_confirmation(self):
        vendor, cms, _ = self.build()
        self.bind_emby(vendor)
        cms.status = self.bound_status()
        vendor.UserBot._on_callback(None, callback(CALLBACK_UNBIND))
        self.assertEqual(cms.unbind_calls, [])
        self.assertTrue(
            any("确认解绑" in m["text"] for m in vendor.messages)
        )
        vendor.UserBot._on_callback(
            None, callback(CALLBACK_UNBIND_YES)
        )
        self.assertEqual(cms.unbind_calls, ["emby-1"])
        self.assertTrue(
            any("115 解绑成功" in m["text"] for m in vendor.messages)
        )

    def test_unbind_cancel_keeps_binding(self):
        vendor, cms, _ = self.build()
        self.bind_emby(vendor)
        cms.status = self.bound_status()
        vendor.UserBot._on_callback(None, callback(CALLBACK_UNBIND))
        vendor.UserBot._on_callback(None, callback(CALLBACK_UNBIND_NO))
        self.assertEqual(cms.unbind_calls, [])
        self.assertTrue(
            any("已绑定" in m["text"] for m in vendor.messages)
        )

    def test_refresh_status_button(self):
        vendor, cms, _ = self.build()
        self.bind_emby(vendor)
        cms.status = self.bound_status()
        before = cms.status_calls
        vendor.UserBot._on_callback(None, callback(CALLBACK_STATUS))
        self.assertEqual(cms.status_calls, before + 1)

    def test_set_commands_is_idempotent(self):
        vendor, _, _ = self.build()
        vendor.UserBot._set_commands(None)
        vendor.UserBot._set_commands(None)
        self.assertEqual(
            [item["command"] for item in vendor.commands].count("bind115"),
            1,
        )

    def test_failed_command_read_does_not_wipe_menu(self):
        vendor, _, _ = self.build()
        original_api = vendor._tg_api

        def flaky_api(method, data=None, token=None):
            if method == "getMyCommands":
                return None
            return original_api(method, data, token)

        vendor._tg_api = flaky_api
        vendor.UserBot._set_commands(None)
        self.assertEqual(
            [item["command"] for item in vendor.commands],
            ["start", "bind"],
        )

    def test_abnormal_status_still_offers_unbind(self):
        vendor, cms, _ = self.build()
        self.bind_emby(vendor)
        cms.status = {
            "bound": True,
            "115_user_name": "115***user",
            "client_label": "115生活_支付宝小程序",
            "account_ok": False,
            "account_status": "invalid",
            "account_message": "115 登录凭证已失效",
        }
        vendor.UserBot._on_message(None, message())
        self.assertIn("异常", vendor.messages[-1]["text"])
        raw = vendor.messages[-1]["reply_markup"]
        markup = json.loads(raw) if isinstance(raw, str) else raw
        labels = [
            button["text"]
            for row in markup["inline_keyboard"]
            for button in row
        ]
        self.assertIn("🗑 解绑 115", labels)

    def test_qr_poll_retries_transient_error(self):
        cms = FlakyCMS()
        vendor, cms, service = self.build(cms=cms)
        self.bind_emby(vendor)
        cms.status = self.bound_status()
        vendor.UserBot._on_callback(None, callback(CALLBACK_QR))
        self.assertEqual(cms.complete_calls, ["emby-1"])
        self.assertGreaterEqual(cms.poll_calls, 2)


if __name__ == "__main__":
    unittest.main()
