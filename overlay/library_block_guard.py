"""Fail-closed library-attribution guard for arrival notifications (M-3/P-7).

Replaces the previous fail-open behaviour: when Emby library resolution raises
(connection-pool exhaustion, read timeout, upstream outage) the notification is
deferred instead of being published as if the item belonged to an allowed
library.

Deferred events are retried with a bounded worker (concurrency 2, per-resolve
timeout 8s, exponential backoff, 10 minute deadline).  A retry either:

* suppresses the event when it resolves into blocked libraries only,
* publishes it once when it resolves into an allowed or shared library,
* drops it with an explicit ``dropped_after_deadline`` log when resolution keeps
  failing, so a blocked library can never leak through an outage.

All counters are process-local and exposed through :func:`snapshot`.
"""

from __future__ import annotations

import collections
import hashlib
import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor

logger = logging.getLogger("uvicorn")

MAX_QUEUE = 200
RESOLVE_TIMEOUT = 8.0
RETRY_DEADLINE = 600.0
RETRY_FIRST_DELAY = 60.0
RETRY_MAX_DELAY = 300.0

_lock = threading.RLock()
_queue: "collections.deque[_Deferred]" = collections.deque(maxlen=MAX_QUEUE)
_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="ep-libguard")
_started = False
_counters = collections.Counter()


class _Deferred:
    __slots__ = (
        "key",
        "event_type",
        "data",
        "handler",
        "args",
        "kwargs",
        "resolve",
        "blocked",
        "emit",
        "deadline",
        "next_at",
        "attempts",
    )

    def __init__(self, key, event_type, data, handler, args, kwargs, resolve, blocked, emit):
        self.key = key
        self.event_type = event_type
        self.data = data
        self.handler = handler
        self.args = args
        self.kwargs = kwargs
        self.resolve = resolve
        self.blocked = set(blocked or ())
        self.emit = emit
        self.deadline = time.time() + RETRY_DEADLINE
        self.next_at = time.time() + RETRY_FIRST_DELAY
        self.attempts = 0


def _event_key(data, event_type: str) -> str:
    try:
        blob = json.dumps(data, sort_keys=True, ensure_ascii=False, default=str)
    except Exception:
        blob = repr(data)
    digest = hashlib.sha256(f"{event_type}|{blob}".encode("utf-8", "ignore")).hexdigest()
    return digest


def snapshot() -> dict:
    with _lock:
        return {
            "queued": len(_queue),
            "counters": dict(_counters),
        }


def _ensure_worker() -> None:
    global _started
    with _lock:
        if _started:
            return
        _started = True
    threading.Thread(target=_worker, name="ep-libguard-worker", daemon=True).start()


def defer(handler, data, event_type, args, kwargs, *, resolve, blocked, emit, reason):
    """Queue a notification whose library attribution failed.

    Returns ``None`` so the caller suppresses the immediate publish.
    """

    _counters[f"deferred_{reason}"] += 1
    key = _event_key(data, event_type)
    item = _Deferred(key, event_type, data, handler, args, kwargs, resolve, blocked, emit)
    dropped = 0
    with _lock:
        if any(existing.key == key for existing in _queue):
            _counters["deferred_duplicate"] += 1
            return None
        if len(_queue) >= MAX_QUEUE:
            _queue.popleft()
            dropped = 1
            _counters["deferred_queue_overflow"] += 1
        _queue.append(item)
    if dropped:
        logger.error("[EP-LIBRARY-BLOCK] deferred_queue_overflow dropped_oldest")
    logger.warning(
        "[EP-LIBRARY-BLOCK] notification_deferred reason=%s event=%s key=%s blocked=%s",
        reason,
        event_type,
        key[:12],
        len(item.blocked),
    )
    _ensure_worker()
    return None


def _resolve(item: _Deferred):
    future = _executor.submit(item.resolve, item.data, item.event_type)
    return future.result(timeout=RESOLVE_TIMEOUT)


def resolve_now(resolve, data, event_type):
    """Resolve with the same bounded pool used by retries."""

    future = _executor.submit(resolve, data, event_type)
    return future.result(timeout=RESOLVE_TIMEOUT)


def _worker() -> None:
    while True:
        time.sleep(10)
        process_due()


def process_due(now: float | None = None) -> dict:
    """Process retries that are due; separated from the loop for testing."""

    current = time.time() if now is None else now
    due: list[_Deferred] = []
    with _lock:
        for item in list(_queue):
            if current >= item.next_at:
                due.append(item)
    stats = {"suppressed": 0, "delivered": 0, "retry_failed": 0, "dropped": 0}
    for item in due:
        try:
            matched = _resolve(item)
        except Exception:
            item.attempts += 1
            if time.time() > item.deadline:
                _drop(item, "dropped_after_deadline")
                stats["dropped"] += 1
            else:
                item.next_at = time.time() + min(
                    RETRY_FIRST_DELAY * (2 ** min(item.attempts, 4)), RETRY_MAX_DELAY
                )
                _counters["retry_failed"] += 1
                stats["retry_failed"] += 1
                logger.warning(
                    "[EP-LIBRARY-BLOCK] retry_failed event=%s key=%s attempt=%s",
                    item.event_type,
                    item.key[:12],
                    item.attempts,
                )
            continue

        matched = set(matched or ())
        if matched and matched.issubset(item.blocked):
            _drop(item, "suppressed_after_retry")
            stats["suppressed"] += 1
            logger.info(
                "[EP-LIBRARY-BLOCK] notification_suppressed_library_ids event=%s libraries=%s",
                item.event_type,
                ",".join(sorted(matched)),
            )
            continue

        try:
            item.emit(item.handler, item.data, item.event_type, *item.args, **item.kwargs)
            _counters["delivered_after_retry"] += 1
            stats["delivered"] += 1
            logger.info(
                "[EP-LIBRARY-BLOCK] notification_delivered_after_retry event=%s key=%s",
                item.event_type,
                item.key[:12],
            )
        except Exception:
            _counters["emit_failed"] += 1
            logger.exception(
                "[EP-LIBRARY-BLOCK] emit_failed event=%s key=%s",
                item.event_type,
                item.key[:12],
            )
        _drop(item, None)
    return stats


def _drop(item: _Deferred, counter: str | None) -> None:
    with _lock:
        try:
            _queue.remove(item)
        except ValueError:
            pass
    if counter:
        _counters[counter] += 1


__all__ = ["defer", "snapshot"]
