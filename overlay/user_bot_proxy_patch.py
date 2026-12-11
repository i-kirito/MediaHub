"""Reliable proxy-aware polling for the EmbyPulse user bot.

The vendor ``UserBot`` starts a Telegram poller and a scheduler from the same
``start`` method. Its ``stop`` method only flips ``running`` and does not wait
for the long-poll request to finish. Calling it during a settings save can
therefore leave two ``getUpdates`` consumers alive and produce Telegram 409s.

This patch keeps the vendor scheduler, but owns the Telegram poller lifecycle:

* each supervised poller has a private stop event and captured token;
* a stop wakes the poller and waits a bounded amount of time;
* a new token never reuses an old poller;
* the vendor poller is stopped/joined only when it is actually alive;
* 409s are treated as an external ``getUpdates`` owner and use interruptible
  30/60/120/240/300 second backoff.
"""

# The vendor integration crosses optional bytecode-only boundaries where a
# broad catch is intentional: one failed Telegram/config call must not kill
# the lifecycle supervisor.
# ruff: noqa: BLE001, S110

from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)
HEARTBEAT = Path("/tmp/ep_userbot_poller_heartbeat.json")
_LOCK = threading.RLock()
_POLL_REQUEST_TIMEOUT = 15.0
_POLL_JOIN_TIMEOUT = 16.0
_VENDOR_JOIN_TIMEOUT = 36.0
_RETRY_DELAYS = (30.0, 60.0, 120.0, 240.0, 300.0)
_STATE: dict[str, Any] = {
    "stop": False,
    "thread": None,
    "stop_event": None,
    "module": None,
    "token": "",
    "generation": 0,
    "installed_module": None,
}


def _log(msg: str) -> None:
    logger.info(msg)
    print(msg, flush=True)


def _redact(value: Any, token: str = "") -> str:
    """Keep exception/configuration messages from exposing a bot token."""

    text = str(value)
    if token:
        text = text.replace(token, "<redacted>")
    return text


def _proxy_dict(cfg: Any) -> dict[str, str] | None:
    try:
        proxy = str(cfg.get("proxy_url") or "").strip()
    except Exception:
        proxy = ""
    if not proxy:
        return None
    return {"http": proxy, "https": proxy}


def _write_hb(**extra: Any) -> None:
    payload = {
        "ts": time.time(),
        "iso": time.strftime("%Y-%m-%d %H:%M:%S"),
        **extra,
    }
    try:
        HEARTBEAT.write_text(
            json.dumps(payload, ensure_ascii=False),
            encoding="utf-8",
        )
    except Exception:
        pass


def _ensure_session(module: Any):
    import requests

    cfg = getattr(module, "cfg", None)
    proxies = _proxy_dict(cfg)
    sess = getattr(module, "_tg_session", None)
    if sess is None:
        sess = requests.Session()
        module._tg_session = sess
    try:
        sess.proxies.clear()
        if proxies:
            sess.proxies.update(proxies)
        if hasattr(sess, "trust_env"):
            sess.trust_env = False
    except Exception as exc:
        _log(f"[EP-USERBOT-PROXY] session_apply_failed: {_redact(exc)}")
    try:
        if hasattr(module, "_tg_session_proxy"):
            module._tg_session_proxy = (
                (proxies or {}).get("https")
                or (proxies or {}).get("http")
                or ""
            )
    except Exception:
        pass
    return sess, (proxies or {})


def _token(module: Any) -> str:
    cfg = getattr(module, "cfg", None)
    try:
        return str(cfg.get("tg_user_bot_token") or "")
    except Exception:
        return ""


def _thread_alive(thread: Any) -> bool:
    try:
        return bool(thread is not None and thread.is_alive())
    except Exception:
        return False


def _wait_interruptible(stop_event: threading.Event, seconds: float) -> bool:
    """Wait for a retry delay, returning whether the event interrupted it."""

    return stop_event.wait(max(0.0, float(seconds)))


def _retry_delay(conflict_count: int) -> float:
    index = max(0, int(conflict_count) - 1)
    return _RETRY_DELAYS[min(index, len(_RETRY_DELAYS) - 1)]


def _call_handler(label: str, fn: Any, *args: Any, token: str = "") -> None:
    t0 = time.time()
    try:
        ret = fn(*args)
        _log(
            f"[EP-USERBOT-PROXY] {label}_ok "
            f"dt={time.time() - t0:.2f}s "
            f"ret={_redact(repr(ret), token)}"
        )
    except Exception as exc:
        _log(
            f"[EP-USERBOT-PROXY] {label}_error "
            f"dt={time.time() - t0:.2f}s "
            f"{type(exc).__name__}: {_redact(exc, token)}"
        )


def _dispatch(module: Any, bot: Any, update: dict[str, Any], token: str = "") -> None:
    del module
    if "message" in update:
        message = update.get("message") or {}
        text = str(message.get("text") or message.get("caption") or "")
        chat = message.get("chat") or {}
        _log(
            "[EP-USERBOT-PROXY] "
            f"message chat={chat.get('id')} type={chat.get('type')} "
            f"text_length={len(text)}"
        )
        handler = getattr(bot, "_on_message", None)
        if handler is not None:
            _call_handler("on_message", handler, message, token=token)
        return
    if "callback_query" in update:
        cq = update.get("callback_query") or {}
        _log(
            "[EP-USERBOT-PROXY] "
            "callback data="
            f"{_redact(str(cq.get('data') or '')[:120], token)!r}"
        )
        handler = getattr(bot, "_on_callback", None)
        if handler is not None:
            _call_handler("on_callback", handler, cq, token=token)


def _original_vendor_stop(module: Any, bot: Any) -> Any:
    original = getattr(module, "_ep_userbot_proxy_original_stop", None)
    if original is None:
        return None
    try:
        return original(bot)
    except TypeError:
        return original.__get__(bot, type(bot))()


def _stop_vendor_poller(module: Any, bot: Any) -> bool:
    """Stop a pre-existing vendor poller and report whether it is gone."""

    vendor_thread = getattr(bot, "poll_thread", None)
    managed_thread = _STATE.get("thread")
    if not _thread_alive(vendor_thread) or vendor_thread is managed_thread:
        return True

    try:
        _original_vendor_stop(module, bot)
    except Exception as exc:
        _log(
            "[EP-USERBOT-PROXY] vendor_poll_stop_error: "
            f"{type(exc).__name__}: {_redact(exc, _token(module))}"
        )
    try:
        bot.running = False
    except Exception:
        pass
    try:
        vendor_thread.join(timeout=_VENDOR_JOIN_TIMEOUT)
    except Exception as exc:
        _log(
            "[EP-USERBOT-PROXY] vendor_poll_join_error: "
            f"{type(exc).__name__}: {_redact(exc, _token(module))}"
        )
    if _thread_alive(vendor_thread):
        _log("[EP-USERBOT-PROXY] vendor_poll_join_timeout")
        return False
    else:
        _log("[EP-USERBOT-PROXY] vendor_poll_stopped")
    return True


def _clear_managed_thread(thread: threading.Thread | None = None) -> None:
    with _LOCK:
        current = _STATE.get("thread")
        if thread is not None and current is not thread:
            return
        _STATE["thread"] = None
        _STATE["stop_event"] = None
        _STATE["token"] = ""
        _STATE["stop"] = False


def _poller_main(
    module: Any,
    stop_event: threading.Event | None = None,
    token: str | None = None,
    generation: int | None = None,
) -> None:
    bot = getattr(module, "user_bot", None)
    if bot is None:
        _log("[EP-USERBOT-PROXY] no user_bot instance")
        _clear_managed_thread(threading.current_thread())
        return

    if stop_event is None:
        stop_event = threading.Event()
    if token is None:
        token = _token(module)
    token = str(token or "")
    if generation is None:
        generation = int(_STATE.get("generation") or 0)

    if not token:
        _log("[EP-USERBOT-PROXY] missing token")
        _clear_managed_thread(threading.current_thread())
        return
    if _token(module) != token:
        _log("[EP-USERBOT-PROXY] token_changed_before_start")
        _clear_managed_thread(threading.current_thread())
        return

    sess, proxies = _ensure_session(module)
    if stop_event.is_set() or _token(module) != token:
        _clear_managed_thread(threading.current_thread())
        return
    try:
        sess.get(
            f"https://api.telegram.org/bot{token}/deleteWebhook",
            params={"drop_pending_updates": "false"},
            timeout=15,
        )
    except Exception:
        pass

    if stop_event.is_set() or _token(module) != token:
        _clear_managed_thread(threading.current_thread())
        return
    try:
        me = sess.get(
            f"https://api.telegram.org/bot{token}/getMe",
            timeout=15,
        )
        _log(f"[EP-USERBOT-PROXY] getMe status={me.status_code}")
    except Exception as exc:
        _log(
            "[EP-USERBOT-PROXY] getMe_failed: "
            f"{type(exc).__name__}: {_redact(exc, token)}"
        )

    if stop_event.is_set() or _token(module) != token:
        _clear_managed_thread(threading.current_thread())
        return
    offset = int(getattr(bot, "offset", 0) or 0)
    try:
        if HEARTBEAT.exists():
            hb = json.loads(HEARTBEAT.read_text(encoding="utf-8"))
            hb_off = int(hb.get("offset") or 0)
            if hb_off > offset:
                offset = hb_off
                bot.offset = offset
    except Exception:
        pass
    offset = max(offset, 0)
    url = f"https://api.telegram.org/bot{token}/getUpdates"
    _log(
        "[EP-USERBOT-PROXY] "
        f"supervised_poller_start proxy_configured={bool(proxies)} "
        f"offset={offset} generation={generation}"
    )

    error_count = 0
    conflict_count = 0
    while not stop_event.is_set():
        if _token(module) != token:
            _log("[EP-USERBOT-PROXY] token_changed_stop_old_poller")
            break
        _write_hb(
            state="loop",
            offset=offset,
            err_n=error_count,
            proxy=bool(proxies),
            generation=generation,
        )
        try:
            _ensure_session(module)
            res = sess.get(
                url,
                params={"offset": offset, "timeout": 10, "limit": 50},
                timeout=_POLL_REQUEST_TIMEOUT,
            )
            if stop_event.is_set() or _token(module) != token:
                break
            if res.status_code == 409:
                conflict_count += 1
                delay = _retry_delay(conflict_count)
                _log(
                    "[EP-USERBOT-PROXY] "
                    "409 conflict; external getUpdates owner; "
                    f"retry_in={int(delay)}s"
                )
                error_count += 1
                if _wait_interruptible(stop_event, delay):
                    break
                continue
            if res.status_code != 200:
                error_count += 1
                _log(
                    "[EP-USERBOT-PROXY] "
                    f"status={res.status_code} "
                    "body="
                    f"{_redact(str(getattr(res, 'text', '') or '')[:200], token)}"
                )
                if _wait_interruptible(
                    stop_event,
                    min(12.0, 2.0 + error_count),
                ):
                    break
                continue

            error_count = 0
            conflict_count = 0
            data = res.json() if hasattr(res, "json") else {}
            updates = data.get("result") or []
            if not isinstance(updates, list):
                updates = []
            if updates:
                _log(f"[EP-USERBOT-PROXY] received_updates n={len(updates)}")
            for update in updates:
                if stop_event.is_set() or _token(module) != token:
                    break
                try:
                    uid = int(update.get("update_id"))
                    offset = uid + 1
                    bot.offset = offset
                except Exception:
                    pass
                try:
                    _dispatch(module, bot, update, token=token)
                except Exception as exc:
                    _log(
                        "[EP-USERBOT-PROXY] dispatch_error: "
                        f"{type(exc).__name__}: {_redact(exc, token)}"
                    )
            _write_hb(
                state="ok",
                offset=offset,
                last_n=len(updates),
                err_n=0,
                generation=generation,
            )
        except Exception as exc:
            error_count += 1
            _log(
                "[EP-USERBOT-PROXY] poll_exception: "
                f"{type(exc).__name__}: {_redact(exc, token)}"
            )
            _write_hb(
                state="error",
                offset=offset,
                error=_redact(exc, token),
                err_n=error_count,
                generation=generation,
            )
            if _wait_interruptible(
                stop_event,
                min(15.0, 3.0 + error_count),
            ):
                break

    _log("[EP-USERBOT-PROXY] supervised_poller_stop")
    _write_hb(state="stopped", offset=offset, generation=generation)
    _clear_managed_thread(threading.current_thread())


def _stop_supervised(module: Any, timeout: float = _POLL_JOIN_TIMEOUT) -> bool:
    """Signal and bounded-join the currently supervised poller."""

    with _LOCK:
        thread = _STATE.get("thread")
        stop_event = _STATE.get("stop_event")
        if stop_event is not None:
            stop_event.set()
        _STATE["stop"] = True
        if thread is None or thread is threading.current_thread():
            if thread is None:
                _STATE["thread"] = None
            return True
    try:
        thread.join(timeout=max(0.0, float(timeout)))
    except Exception as exc:
        _log(
            "[EP-USERBOT-PROXY] supervised_poll_join_error: "
            f"{type(exc).__name__}: {_redact(exc, _token(module))}"
        )
    alive = _thread_alive(thread)
    with _LOCK:
        if not alive and _STATE.get("thread") is thread:
            _STATE["thread"] = None
            _STATE["stop_event"] = None
            _STATE["token"] = ""
            _STATE["stop"] = False
        elif alive:
            _log("[EP-USERBOT-PROXY] supervised_poll_join_timeout")
    return not alive


def _start_scheduler(bot: Any, module: Any) -> Any:
    """Keep exactly one vendor scheduler while never starting vendor polling."""

    with _LOCK:
        scheduler = getattr(bot, "scheduler_thread", None)
        if _thread_alive(scheduler):
            # A vendor poller takeover briefly toggles ``running`` to stop the
            # old long poll. Give a scheduler that observed that flag a chance
            # to finish before deciding whether it can be reused.
            try:
                scheduler.join(timeout=0.1)
            except Exception:
                pass
        if _thread_alive(scheduler):
            _log("[EP-USERBOT-PROXY] vendor_scheduler_reused")
            return scheduler
        scheduler_loop = getattr(bot, "_scheduler_loop", None)
        if scheduler_loop is None or not _token(module):
            return None
        scheduler = threading.Thread(
            target=scheduler_loop,
            name="ep-userbot-scheduler",
            daemon=True,
        )
        bot.scheduler_thread = scheduler
        scheduler.start()
    _log("[EP-USERBOT-PROXY] vendor_scheduler_started")
    return scheduler


def _start_supervised(module: Any) -> bool:
    token = _token(module)
    if not token:
        _stop_supervised(module)
        _log("[EP-USERBOT-PROXY] supervised_start_skipped missing_token")
        return False

    with _LOCK:
        current = _STATE.get("thread")
        current_token = str(_STATE.get("token") or "")
        current_event = _STATE.get("stop_event")
        if (
            _thread_alive(current)
            and current_token == token
            and current_event is not None
            and not current_event.is_set()
        ):
            _STATE["module"] = module
            _STATE["stop"] = False
            _log("[EP-USERBOT-PROXY] supervised_poller_already_running")
            return True

    if (
        current is not None
        and current is not threading.current_thread()
        and not _stop_supervised(module)
    ):
        _log(
            "[EP-USERBOT-PROXY] "
            "supervised_poller_not_replaced_join_timeout"
        )
        return False

    with _LOCK:
        current = _STATE.get("thread")
        current_token = str(_STATE.get("token") or "")
        current_event = _STATE.get("stop_event")
        if (
            _thread_alive(current)
            and current_token == token
            and current_event is not None
            and not current_event.is_set()
        ):
            _log("[EP-USERBOT-PROXY] supervised_poller_already_running")
            return True
        stop_event = threading.Event()
        generation = int(_STATE.get("generation") or 0) + 1
        thread = threading.Thread(
            target=_poller_main,
            args=(module, stop_event, token, generation),
            name="ep-userbot-supervised-poller",
            daemon=True,
        )
        _STATE.update(
            {
                "stop": False,
                "thread": thread,
                "stop_event": stop_event,
                "module": module,
                "token": token,
                "generation": generation,
            }
        )
        thread.start()
    _log(
        "[EP-USERBOT-PROXY] supervised_poller_started "
        f"generation={generation}"
    )
    return True


def _wrap_vendor_start(module: Any) -> None:
    UserBot = getattr(module, "UserBot", None)
    if UserBot is None:
        return
    if getattr(UserBot.start, "__ep_userbot_supervised__", False):
        return
    orig_stop = UserBot.stop
    module._ep_userbot_proxy_original_stop = orig_stop

    def start(self: Any, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        token = _token(module)
        if not token:
            self.running = False
            _stop_supervised(module)
            _log("[EP-USERBOT-PROXY] start_skipped missing_token")
            return None

        try:
            if hasattr(self, "_set_commands"):
                self._set_commands()
        except Exception as exc:
            _log(
                "[EP-USERBOT-PROXY] set_commands_err: "
                f"{type(exc).__name__}: {_redact(exc, token)}"
            )

        if not _stop_vendor_poller(module, self):
            try:
                self.running = False
            except Exception:
                pass
            _log(
                "[EP-USERBOT-PROXY] "
                "start_deferred vendor_poller_still_running"
            )
            return None
        try:
            self.running = True
        except Exception:
            pass
        _start_scheduler(self, module)
        _start_supervised(module)
        return None

    def stop(self: Any, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        try:
            self.running = False
        except Exception:
            pass
        _stop_supervised(module)
        _stop_vendor_poller(module, self)
        return None

    start.__ep_userbot_supervised__ = True  # type: ignore[attr-defined]
    UserBot.start = start  # type: ignore[method-assign]
    UserBot.stop = stop  # type: ignore[method-assign]


def install_user_bot_proxy_patch(app: Any | None = None) -> bool:
    try:
        from app.services import user_bot_service as module

        _wrap_vendor_start(module)
        _ensure_session(module)

        with _LOCK:
            boot_started = _STATE.get("installed_module") is module
            _STATE["installed_module"] = module

        if not boot_started:

            def _bg() -> None:
                time.sleep(2.0)
                try:
                    bot = getattr(module, "user_bot", None)
                    if bot is not None and hasattr(bot, "stop"):
                        bot.stop()
                except Exception as exc:
                    _log(
                        "[EP-USERBOT-PROXY] boot_stop_error: "
                        f"{type(exc).__name__}: {_redact(exc)}"
                    )
                bot = getattr(module, "user_bot", None)
                if bot is not None:
                    if _thread_alive(getattr(bot, "poll_thread", None)):
                        _log(
                            "[EP-USERBOT-PROXY] "
                            "takeover_deferred vendor_poller_still_running"
                        )
                        return
                    try:
                        bot.running = True
                    except Exception:
                        pass
                    _start_scheduler(bot, module)
                _start_supervised(module)
                _log("[EP-USERBOT-PROXY] supervised_takeover_done")

            threading.Thread(
                target=_bg,
                name="ep-userbot-proxy-boot",
                daemon=True,
            ).start()
        if app is not None:
            try:
                app.state.ep_userbot_proxy_patch = "installed"
            except Exception:
                pass
        _log("[EP-USERBOT-PROXY] installed supervised=True direct_dispatch=True")
        return True
    except Exception as exc:
        _log(
            "[EP-USERBOT-PROXY] install_failed: "
            f"{type(exc).__name__}: {_redact(exc)}"
        )
        try:
            if app is not None:
                app.state.ep_userbot_proxy_patch = "failed"
        except Exception:
            pass
        return False
