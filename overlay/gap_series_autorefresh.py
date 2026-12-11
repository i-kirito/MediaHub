from __future__ import annotations

import asyncio
import inspect
import logging
import re
import threading
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any


logger = logging.getLogger(__name__)

WEBHOOK_EVENT = "webhook.received"
SUPPORTED_EVENTS = frozenset({"item.added", "library.new"})
SERIES_ID_PATTERN = re.compile(r"^[A-Za-z0-9-]{1,64}$")
DEFAULT_DEBOUNCE_SECONDS = 6.0
DEFAULT_POLL_SECONDS = 0.75
DEFAULT_BUSY_RETRY_SECONDS = 20.0
DEFAULT_REFRESH_TIMEOUT_SECONDS = 75.0
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_RETRY_DELAYS = (30.0, 60.0)
DEFAULT_MAX_PENDING = 512


def _value(mapping: Mapping[str, Any] | None, key: str) -> Any:
    if not isinstance(mapping, Mapping):
        return None
    if key in mapping:
        return mapping.get(key)
    target = key.lower()
    for candidate, value in mapping.items():
        if str(candidate).lower() == target:
            return value
    return None


def _clean_title(value: Any) -> str:
    return " ".join(str(value or "").split())[:160]


def series_from_webhook(event: Any, payload: Any) -> tuple[str, str] | None:
    event_name = str(event or "").strip().lower()
    if event_name not in SUPPORTED_EVENTS or not isinstance(payload, Mapping):
        return None

    item = _value(payload, "Item")
    if not isinstance(item, Mapping):
        return None

    item_type = str(_value(item, "Type") or "").strip().lower()
    if item_type in {"movie", "boxset", "musicvideo", "video"}:
        return None

    if item_type == "series":
        series_id = _value(item, "Id")
        title = _clean_title(_value(item, "Name"))
    elif item_type in {"episode", "season"}:
        series_id = _value(item, "SeriesId")
        title = _clean_title(
            _value(item, "SeriesName")
            or _value(payload, "SeriesName")
            or _value(item, "Name")
        )
    elif not item_type:
        series_id = _value(item, "SeriesId")
        title = _clean_title(_value(item, "SeriesName"))
    else:
        return None

    series_id_text = str(series_id or "").strip()
    if not SERIES_ID_PATTERN.fullmatch(series_id_text):
        return None
    return series_id_text, title or f"Emby {series_id_text}"


@dataclass(slots=True)
class _PendingRefresh:
    series_id: str
    title: str
    due_at: float
    attempts: int = 0
    busy_reported: bool = False


async def _default_refresh_series(series_id: str) -> dict[str, Any]:
    from overlay.refiner_engine.routers import gaps

    return await gaps.refresh_gap_series(
        gaps.GapRefreshSeriesPayload(series_id=series_id)
    )


def _default_busy_check() -> bool:
    from overlay.refiner_engine.routers import gaps

    return bool(
        gaps._gap_scan_is_running()
        or gaps._gap_auto_fill_is_running()
    )


class GapSeriesAutoRefreshCoordinator:
    def __init__(
        self,
        *,
        refresh_series: Callable[[str], Awaitable[dict[str, Any]]] | None = None,
        busy_check: Callable[[], bool] | None = None,
        clock: Callable[[], float] = time.monotonic,
        debounce_seconds: float = DEFAULT_DEBOUNCE_SECONDS,
        poll_seconds: float = DEFAULT_POLL_SECONDS,
        busy_retry_seconds: float = DEFAULT_BUSY_RETRY_SECONDS,
        refresh_timeout_seconds: float = DEFAULT_REFRESH_TIMEOUT_SECONDS,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        retry_delays: tuple[float, ...] = DEFAULT_RETRY_DELAYS,
        max_pending: int = DEFAULT_MAX_PENDING,
    ) -> None:
        self._refresh_series = refresh_series or _default_refresh_series
        self._busy_check = busy_check or _default_busy_check
        self._clock = clock
        self._debounce_seconds = max(0.0, float(debounce_seconds))
        self._poll_seconds = max(0.05, float(poll_seconds))
        self._busy_retry_seconds = max(1.0, float(busy_retry_seconds))
        self._refresh_timeout_seconds = max(1.0, float(refresh_timeout_seconds))
        self._max_attempts = max(1, int(max_attempts))
        self._retry_delays = tuple(max(0.0, float(v)) for v in retry_delays)
        self._max_pending = max(1, int(max_pending))
        self._pending: dict[str, _PendingRefresh] = {}
        self._lock = threading.Lock()
        self._task: asyncio.Task[None] | None = None
        self._stopping = False

    def observe(self, event: Any, payload: Any) -> bool:
        resolved = series_from_webhook(event, payload)
        if resolved is None:
            return False
        series_id, title = resolved
        now = self._clock()
        with self._lock:
            pending = self._pending.get(series_id)
            if pending is None:
                if len(self._pending) >= self._max_pending:
                    logger.warning(
                        "[GAP-AUTO-REFRESH] queue_full pending=%s dropped=%s",
                        len(self._pending),
                        series_id,
                    )
                    return False
                self._pending[series_id] = _PendingRefresh(
                    series_id=series_id,
                    title=title,
                    due_at=now + self._debounce_seconds,
                )
                queued = True
            else:
                pending.title = title or pending.title
                pending.due_at = now + self._debounce_seconds
                pending.busy_reported = False
                queued = False
        if queued:
            logger.info(
                "[GAP-AUTO-REFRESH] queued series=%s title=%s",
                series_id,
                title,
            )
        return True

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)

    def _take_due(self, now: float) -> _PendingRefresh | None:
        with self._lock:
            due = [
                pending
                for pending in self._pending.values()
                if pending.due_at <= now
            ]
            if not due:
                return None
            pending = min(due, key=lambda item: (item.due_at, item.series_id))
            self._pending.pop(pending.series_id, None)
            return pending

    def _requeue(
        self,
        pending: _PendingRefresh,
        *,
        due_at: float,
        attempts: int,
        busy_reported: bool,
    ) -> None:
        pending.due_at = due_at
        pending.attempts = attempts
        pending.busy_reported = busy_reported
        with self._lock:
            current = self._pending.get(pending.series_id)
            if current is None:
                self._pending[pending.series_id] = pending
            else:
                current.due_at = min(current.due_at, due_at)
                current.attempts = max(current.attempts, attempts)
                current.busy_reported = current.busy_reported and busy_reported

    async def process_due(self, now: float | None = None) -> int:
        pending = self._take_due(self._clock() if now is None else now)
        if pending is None:
            return 0

        try:
            busy = bool(self._busy_check())
        except Exception as exc:
            busy = True
            logger.warning(
                "[GAP-AUTO-REFRESH] busy_check_failed series=%s error=%s",
                pending.series_id,
                exc,
            )

        current = self._clock()
        if busy:
            reported = pending.busy_reported
            self._requeue(
                pending,
                due_at=current + self._busy_retry_seconds,
                attempts=pending.attempts,
                busy_reported=True,
            )
            if not reported:
                logger.info(
                    "[GAP-AUTO-REFRESH] deferred busy series=%s",
                    pending.series_id,
                )
            return 1

        attempts = pending.attempts + 1
        try:
            result = self._refresh_series(pending.series_id)
            if inspect.isawaitable(result):
                result = await asyncio.wait_for(
                    result,
                    timeout=self._refresh_timeout_seconds,
                )
            response = result if isinstance(result, Mapping) else {}
            if str(response.get("status") or "").lower() != "success":
                raise RuntimeError(str(response.get("message") or "refresh_failed"))
        except asyncio.CancelledError:
            self._requeue(
                pending,
                due_at=current,
                attempts=pending.attempts,
                busy_reported=False,
            )
            raise
        except Exception as exc:
            if attempts < self._max_attempts:
                delay = self._retry_delays[
                    min(attempts - 1, len(self._retry_delays) - 1)
                ] if self._retry_delays else DEFAULT_RETRY_DELAYS[-1]
                self._requeue(
                    pending,
                    due_at=current + delay,
                    attempts=attempts,
                    busy_reported=False,
                )
                logger.warning(
                    "[GAP-AUTO-REFRESH] retry series=%s attempt=%s/%s delay=%ss error=%s",
                    pending.series_id,
                    attempts,
                    self._max_attempts,
                    int(delay),
                    exc,
                )
            else:
                logger.error(
                    "[GAP-AUTO-REFRESH] abandoned series=%s attempts=%s error=%s",
                    pending.series_id,
                    attempts,
                    exc,
                )
            return 1

        logger.info(
            "[GAP-AUTO-REFRESH] refreshed series=%s title=%s message=%s",
            pending.series_id,
            pending.title,
            response.get("message") or "ok",
        )
        return 1

    async def run(self) -> None:
        while not self._stopping:
            try:
                processed = await self.process_due()
                if not processed:
                    await asyncio.sleep(self._poll_seconds)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("[GAP-AUTO-REFRESH] worker_failed error=%s", exc)
                await asyncio.sleep(self._poll_seconds)

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stopping = False
        self._task = asyncio.create_task(self.run(), name="ep-gap-auto-refresh")

    async def stop(self) -> None:
        self._stopping = True
        task = self._task
        self._task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


def install(app: Any) -> GapSeriesAutoRefreshCoordinator | None:
    current = getattr(app.state, "ep_gap_series_autorefresh", None)
    if isinstance(current, GapSeriesAutoRefreshCoordinator):
        return current

    from app.routers import webhook

    coordinator = GapSeriesAutoRefreshCoordinator()

    def on_webhook(event: Any, payload: Any) -> None:
        try:
            coordinator.observe(event, payload)
        except Exception as exc:
            logger.exception("[GAP-AUTO-REFRESH] observe_failed error=%s", exc)

    webhook.bus.subscribe(WEBHOOK_EVENT, on_webhook)

    async def shutdown() -> None:
        webhook.bus.unsubscribe(WEBHOOK_EVENT, on_webhook)
        await coordinator.stop()

    app.add_event_handler("startup", coordinator.start)
    app.add_event_handler("shutdown", shutdown)
    app.state.ep_gap_series_autorefresh = coordinator
    app.state.ep_gap_series_autorefresh_handler = on_webhook
    logger.info(
        "[GAP-AUTO-REFRESH] installed debounce=%ss busy_retry=%ss "
        "timeout=%ss attempts=%s",
        int(DEFAULT_DEBOUNCE_SECONDS),
        int(DEFAULT_BUSY_RETRY_SECONDS),
        int(DEFAULT_REFRESH_TIMEOUT_SECONDS),
        DEFAULT_MAX_ATTEMPTS,
    )
    return coordinator


__all__ = [
    "GapSeriesAutoRefreshCoordinator",
    "install",
    "series_from_webhook",
]
