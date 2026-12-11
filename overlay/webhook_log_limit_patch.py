"""Rate-limit only the legacy Webhook URL-token deprecation warning."""

from __future__ import annotations

import threading
import time
from typing import Any, Callable


DEPRECATION_WARNING = (
    "[Webhook] DEPRECATED: Token 通过 URL 查询参数传递，存在日志泄露风险。"
    "请改用 X-Webhook-Token Header。"
)
DEFAULT_INTERVAL_SECONDS = 60 * 60


class _RateLimitedWebhookLogger:
    def __init__(
        self,
        target: Any,
        *,
        interval_seconds: float,
        clock: Callable[[], float],
    ) -> None:
        self._target = target
        self._interval_seconds = max(1.0, float(interval_seconds))
        self._clock = clock
        self._lock = threading.Lock()
        self._last_warning_at = 0.0
        self._suppressed = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target, name)

    def warning(self, message: Any, *args: Any, **kwargs: Any) -> Any:
        if str(message) != DEPRECATION_WARNING or args:
            return self._target.warning(message, *args, **kwargs)

        now = self._clock()
        with self._lock:
            elapsed = now - self._last_warning_at
            if self._last_warning_at and elapsed < self._interval_seconds:
                self._suppressed += 1
                return None
            suppressed = self._suppressed
            self._suppressed = 0
            self._last_warning_at = now

        suffix = (
            f"（过去 {int(elapsed)} 秒已合并 {suppressed} 条重复警告）"
            if suppressed
            else ""
        )
        return self._target.warning(f"{DEPRECATION_WARNING}{suffix}", **kwargs)


def install_webhook_log_limit_patch(
    app: Any | None = None,
    *,
    webhook_module: Any | None = None,
    interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
    clock: Callable[[], float] = time.monotonic,
) -> bool:
    """Keep compatibility while preventing legacy callers from flooding logs."""

    if webhook_module is None:
        from app.routers import webhook as webhook_module

    current = getattr(webhook_module, "logger", None)
    if current is None:
        return False
    if isinstance(current, _RateLimitedWebhookLogger):
        if app is not None:
            app.state.ep_webhook_deprecation_log_limit = "installed"
        return True

    webhook_module.logger = _RateLimitedWebhookLogger(
        current,
        interval_seconds=interval_seconds,
        clock=clock,
    )
    if app is not None:
        app.state.ep_webhook_deprecation_log_limit = "installed"
    return True


__all__ = [
    "DEFAULT_INTERVAL_SECONDS",
    "DEPRECATION_WARNING",
    "install_webhook_log_limit_patch",
]
