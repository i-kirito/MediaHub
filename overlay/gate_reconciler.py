from __future__ import annotations

import logging
import math
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable

from .account_gate import ACCOUNT_GATE_REASON_CODES, AccountGateError
from .gate_store import ACTIVATED, GateRecord


logger = logging.getLogger(__name__)

UNHEALTHY_NOTIFICATION_EVENT = "115_binding_unhealthy"
DEFAULT_NOTIFICATION_COOLDOWN_SECONDS = 300.0


class _DiagnosticErrorCategory(str, Enum):
    """Finite, non-sensitive categories for account-gate diagnostics."""

    TIMEOUT = "timeout"
    HTTP_401 = "http_401"
    HTTP_403 = "http_403"
    HTTP_404 = "http_404"
    HTTP_5XX = "http_5xx"
    HTTP_OTHER = "http_other"
    UNKNOWN = "unknown"


_DIAGNOSTIC_STAGE_BINDING_STATUS = "binding_status_query"
_DIAGNOSTIC_STAGE_ACCOUNT_SYNC = "account_sync"
_NO_HTTP_STATUS = "none"
_NO_REASON_CODE = "unknown"
_MISSING_USER_ERROR = "emby_user_missing"
_TIMEOUT_TYPE_NAMES = frozenset(
    {
        "Timeout",
        "TimeoutError",
        "ConnectTimeout",
        "ConnectTimeoutError",
        "ReadTimeout",
        "ReadTimeoutError",
        "WriteTimeout",
        "PoolTimeout",
        "ServerTimeoutError",
        "TimeoutException",
    }
)


def _safe_attribute(value: Any, name: str) -> Any:
    """Read diagnostic metadata without allowing it to mask the source error."""

    try:
        return getattr(value, name, None)
    except BaseException:
        return None


def _exception_chain(exc: BaseException) -> tuple[BaseException, ...]:
    """Return a bounded cause/context chain without reading exception text."""

    chain: list[BaseException] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    while (
        isinstance(current, BaseException)
        and id(current) not in seen
        and len(chain) < 8
    ):
        seen.add(id(current))
        chain.append(current)
        cause = _safe_attribute(current, "__cause__")
        context = _safe_attribute(current, "__context__")
        current = cause if isinstance(cause, BaseException) else context
    return tuple(chain)


def _http_status(value: Any) -> int | None:
    """Accept only an integer HTTP status in the valid wire range."""

    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 100 <= value <= 599 else None


def _exception_http_status(exc: BaseException) -> int | None:
    """Extract status from the project's HTTP exception/response shapes."""

    for current in _exception_chain(exc):
        status = _http_status(_safe_attribute(current, "status_code"))
        if status is not None:
            return status

        response = _safe_attribute(current, "response")
        status = _http_status(_safe_attribute(response, "status_code"))
        if status is not None:
            return status

        # urllib.error.HTTPError exposes its status as ``code``.  Restrict
        # this fallback to that concrete exception shape; never infer a
        # status from arbitrary exception fields or text.
        current_type = type(current)
        if (
            current_type.__module__ == "urllib.error"
            and current_type.__name__ == "HTTPError"
        ):
            status = _http_status(_safe_attribute(current, "code"))
            if status is not None:
                return status

        # aiohttp.ClientResponseError uses ``status`` instead of
        # ``status_code``.  Keep this restricted to that known type shape.
        if (
            current_type.__module__.startswith("aiohttp.")
            and current_type.__name__ == "ClientResponseError"
        ):
            status = _http_status(_safe_attribute(current, "status"))
            if status is not None:
                return status
    return None


def _is_timeout_exception(exc: BaseException) -> bool:
    """Recognize timeout exception types, without inspecting their text."""

    for current in _exception_chain(exc):
        for current_type in type(current).__mro__:
            if current_type is TimeoutError:
                return True
            if current_type.__name__ in _TIMEOUT_TYPE_NAMES:
                return True
    return False


def _diagnostic_category(exc: BaseException) -> tuple[str, int | None]:
    """Map an exception to the finite diagnostic category set."""

    status = _exception_http_status(exc)
    if _is_timeout_exception(exc):
        return _DiagnosticErrorCategory.TIMEOUT.value, status
    if status == 401:
        return _DiagnosticErrorCategory.HTTP_401.value, status
    if status == 403:
        return _DiagnosticErrorCategory.HTTP_403.value, status
    if status == 404:
        return _DiagnosticErrorCategory.HTTP_404.value, status
    if status is not None and 500 <= status <= 599:
        return _DiagnosticErrorCategory.HTTP_5XX.value, status
    if status is not None:
        return _DiagnosticErrorCategory.HTTP_OTHER.value, status
    return _DiagnosticErrorCategory.UNKNOWN.value, None


def _exception_reason_code(exc: BaseException) -> str:
    """Read reason codes only from the safe account-gate exception type."""

    for current in _exception_chain(exc):
        if not isinstance(current, AccountGateError):
            continue
        reason_code = _safe_attribute(current, "reason_code")
        if (
            isinstance(reason_code, str)
            and reason_code in ACCOUNT_GATE_REASON_CODES
        ):
            return reason_code
    return _NO_REASON_CODE


def _log_diagnostic_failure(
    *,
    event: str,
    stage: str,
    record: GateRecord,
    exc: BaseException,
) -> None:
    """Log bounded failure metadata while preserving the original exception."""

    try:
        category, status = _diagnostic_category(exc)
        reason_code = _exception_reason_code(exc)
        logger.warning(
            "[EP115-GATE] %s emby_id=%s state=%s stage=%s "
            "error_category=%s http_status=%s reason_code=%s",
            event,
            record.emby_id[:12],
            record.state,
            stage,
            category,
            _NO_HTTP_STATUS if status is None else status,
            reason_code,
        )
    except BaseException:
        # Diagnostics must never replace or alter the source business error.
        return


def _is_missing_user_error(exc: BaseException) -> bool:
    """Accept only the explicit safe 404 read failure from AccountGateError."""

    return bool(
        isinstance(exc, AccountGateError)
        and _safe_attribute(exc, "status_code") == 404
        and _safe_attribute(exc, "reason_code") == "read_failed"
    )


def _log_missing_user(
    record: GateRecord, *, previously_missing: bool, persisted: bool
) -> None:
    """Report a persisted missing user without exposing exception details."""

    try:
        if not persisted:
            event = "emby_user_missing_persist_failed"
            log = logger.warning
        elif previously_missing:
            event = _MISSING_USER_ERROR
            log = logger.info
        else:
            event = _MISSING_USER_ERROR
            log = logger.warning
        log(
            "[EP115-GATE] %s emby_id=%s state=%s stage=%s "
            "error_category=http_404 http_status=404 reason_code=read_failed "
            "persisted=%s",
            event,
            record.emby_id[:12],
            record.state,
            _DIAGNOSTIC_STAGE_ACCOUNT_SYNC,
            "true" if persisted else "false",
        )
    except BaseException:
        return


@dataclass(frozen=True, slots=True)
class ReconcileReport:
    checked: int
    enabled: int
    disabled: int
    failed: int
    missing: int = 0


class GateReconciler:
    """Keep the onboarding gate locked while recording 115 health."""

    def __init__(
        self,
        *,
        gates: Any,
        cms: Any,
        account_gate: Any,
        interval_seconds: int,
        notifier: Callable[..., Any] | None = None,
        clock: Any = time.time,
        notification_cooldown_seconds: float = DEFAULT_NOTIFICATION_COOLDOWN_SECONDS,
    ) -> None:
        self.gates = gates
        self.cms = cms
        self.account_gate = account_gate
        self.interval_seconds = max(1, int(interval_seconds))
        self.notifier = notifier
        self.clock = clock
        try:
            cooldown = float(notification_cooldown_seconds)
        except (TypeError, ValueError) as exc:
            raise ValueError("notification_cooldown_seconds is invalid") from exc
        if not math.isfinite(cooldown) or cooldown < 0:
            raise ValueError("notification_cooldown_seconds is invalid")
        self.notification_cooldown_seconds = cooldown
        self.stop_event = threading.Event()
        self.last_run_at: float | None = None
        self.last_report: ReconcileReport | None = None
        self._notification_lock = threading.Lock()
        self._notified_unhealthy: set[str] = set()
        self._notification_inflight: set[str] = set()
        self._notification_retry_after: dict[str, float] = {}

    @staticmethod
    def _binding_healthy(record: GateRecord, status: Any) -> bool:
        return bool(
            record.state == ACTIVATED
            and isinstance(status, dict)
            and status.get("bound") is True
            and status.get("verified") is True
            and status.get("account_ok") is True
        )

    # Compatibility for callers that used the original private helper.
    _should_enable = _binding_healthy

    def _status_result(
        self, record: GateRecord
    ) -> tuple[dict[str, Any] | None, bool]:
        if record.state != ACTIVATED:
            return None, False
        try:
            status = self.cms.get_binding_status(
                record.emby_id,
                check_account=True,
            )
        except Exception as exc:
            _log_diagnostic_failure(
                event="binding_status_query_failed",
                stage=_DIAGNOSTIC_STAGE_BINDING_STATUS,
                record=record,
                exc=exc,
            )
            return None, False
        if not isinstance(status, dict):
            logger.warning(
                "[EP115-GATE] binding_status_invalid emby_id=%s type=%s",
                record.emby_id[:12],
                type(status).__name__,
            )
            return None, False
        return dict(status), True

    def _status(self, record: GateRecord) -> dict[str, Any] | None:
        """Return one status snapshot for compatibility with older callers."""

        status, _available = self._status_result(record)
        return status

    def _mark_error(self, record: GateRecord, code: str | None) -> bool:
        try:
            self.gates.mark_error(record.emby_id, code)
            return True
        except Exception:
            logger.warning(
                "[EP115-GATE] mark_error_failed emby_id=%s",
                record.emby_id[:12],
            )
            return False

    def _clock_now(self) -> float:
        try:
            value = float(self.clock())
        except (TypeError, ValueError, OverflowError):
            return time.time()
        return value if math.isfinite(value) else time.time()

    def _claim_unhealthy_notification(self, emby_id: str) -> tuple[bool, bool]:
        """Claim one notification attempt.

        The durable GateStore API is preferred.  Small test doubles and older
        deployments may not expose it, so an in-process fallback remains
        available with the same cooldown semantics.
        """

        claim = getattr(self.gates, "claim_notification", None)
        complete = getattr(self.gates, "complete_notification", None)
        clear = getattr(self.gates, "clear_notification", None)
        durable_api = all(
            callable(method) for method in (claim, complete, clear)
        )
        if callable(claim) and durable_api:
            with self._notification_lock:
                if emby_id in self._notified_unhealthy:
                    return False, True
            try:
                try:
                    claimed = claim(
                        emby_id,
                        UNHEALTHY_NOTIFICATION_EVENT,
                        cooldown_seconds=self.notification_cooldown_seconds,
                    )
                except TypeError:
                    # Compatibility with an early store implementation that
                    # did not yet accept the keyword argument.
                    claimed = claim(
                        emby_id,
                        UNHEALTHY_NOTIFICATION_EVENT,
                    )
            except Exception:
                logger.exception(
                    "[EP115-GATE] notification_claim_failed emby_id=%s",
                    emby_id[:12],
                )
                # A failed/ambiguous durable claim must not fall back to an
                # in-memory claim, otherwise a retried request could duplicate
                # a notification that was actually committed.
                return False, True
            return bool(claimed), True

        if callable(claim) and not durable_api:
            logger.warning(
                "[EP115-GATE] notification_store_api_incomplete emby_id=%s",
                emby_id[:12],
            )

        now = self._clock_now()
        with self._notification_lock:
            if (
                emby_id in self._notified_unhealthy
                or emby_id in self._notification_inflight
            ):
                return False, False
            retry_after = self._notification_retry_after.get(emby_id)
            if retry_after is not None and now < retry_after:
                return False, False
            self._notification_inflight.add(emby_id)
        return True, False

    def _complete_unhealthy_notification(
        self, emby_id: str, *, durable: bool
    ) -> None:
        complete = getattr(self.gates, "complete_notification", None)
        if durable and callable(complete):
            try:
                complete(emby_id, UNHEALTHY_NOTIFICATION_EVENT)
            except Exception:
                # The message may already have reached Telegram.  Suppress
                # duplicates in this process while leaving the durable claim
                # available for recovery after a restart.
                logger.exception(
                    "[EP115-GATE] notification_complete_failed emby_id=%s",
                    emby_id[:12],
                )
        with self._notification_lock:
            self._notification_inflight.discard(emby_id)
            self._notification_retry_after.pop(emby_id, None)
            self._notified_unhealthy.add(emby_id)

    def _fail_unhealthy_notification(
        self, emby_id: str, *, durable: bool
    ) -> None:
        # Durable claims intentionally remain pending.  GateStore will permit
        # another attempt once its cooldown elapses.
        if durable:
            return
        with self._notification_lock:
            self._notification_inflight.discard(emby_id)
            self._notification_retry_after[emby_id] = (
                self._clock_now() + self.notification_cooldown_seconds
            )

    def _notify_unhealthy(self, record: GateRecord) -> None:
        """Send a bounded notification for an observed 115 failure."""

        if self.notifier is None or getattr(record, "channel", None) != "tg":
            return
        emby_id = str(getattr(record, "emby_id", "") or "")
        if not emby_id:
            return

        claimed, durable = self._claim_unhealthy_notification(emby_id)
        if not claimed:
            return
        try:
            result = self.notifier(
                emby_id,
                subject_id=getattr(record, "subject_id", None),
                chat_id=getattr(record, "telegram_chat_id", None),
                username=getattr(record, "username", None),
            )
        except Exception:
            logger.exception(
                "[EP115-GATE] unhealthy_notification_failed emby_id=%s",
                emby_id[:12],
            )
            self._fail_unhealthy_notification(emby_id, durable=durable)
            return
        if not result:
            logger.warning(
                "[EP115-GATE] unhealthy_notification_not_delivered emby_id=%s",
                emby_id[:12],
            )
            self._fail_unhealthy_notification(emby_id, durable=durable)
            return
        self._complete_unhealthy_notification(emby_id, durable=durable)

    def _clear_unhealthy_notification(self, record: GateRecord) -> None:
        emby_id = str(getattr(record, "emby_id", "") or "")
        if not emby_id:
            return
        clear = getattr(self.gates, "clear_notification", None)
        clear_succeeded = True
        if callable(clear):
            try:
                clear(emby_id, UNHEALTHY_NOTIFICATION_EVENT)
            except Exception:
                clear_succeeded = False
                logger.exception(
                    "[EP115-GATE] notification_clear_failed emby_id=%s",
                    emby_id[:12],
                )
        if not clear_succeeded:
            return
        with self._notification_lock:
            self._notified_unhealthy.discard(emby_id)
            self._notification_inflight.discard(emby_id)
            self._notification_retry_after.pop(emby_id, None)

    def _reconcile_record(self, record: GateRecord) -> bool | None:
        # Once activation has completed, the Emby account is intentionally
        # left alone. A stale/expired 115 credential already makes the
        # 115-backed media request unavailable; changing IsDisabled here would
        # also block login and override an administrator's policy.
        if record.state == ACTIVATED:
            status, available = self._status_result(record)
            account_ok = (
                status.get("account_ok") if status is not None else None
            )
            if not available or account_ok is None:
                # A transport failure or incomplete CMS response is not proof
                # that a credential expired. Preserve a known unhealthy edge
                # so a temporary outage cannot create repeated notifications.
                if getattr(record, "last_error", None) != "binding_unhealthy":
                    self._mark_error(record, "binding_status_unavailable")
            elif account_ok is False:
                if self._mark_error(record, "binding_unhealthy"):
                    self._notify_unhealthy(record)
            elif self._binding_healthy(record, status):
                self._mark_error(record, None)
                self._clear_unhealthy_notification(record)
            else:
                # ``account_ok=True`` without a complete verified binding is
                # indeterminate, not an expired account.
                if getattr(record, "last_error", None) != "binding_unhealthy":
                    self._mark_error(record, "binding_status_unavailable")
            # ``enabled`` means the durable onboarding gate is terminal, not
            # that this loop wrote an Emby policy.
            return True

        # Pending/failed activation records remain fail-closed. This is the
        # only policy write performed by the reconciler.
        self._clear_unhealthy_notification(record)
        try:
            playback_gate = getattr(self.account_gate, "playback_binding_gate", None)
            if playback_gate is not None:
                playback_gate.restrict_pending(record)
            else:
                self.account_gate.set_disabled(
                    record.emby_id,
                    record.username,
                    disabled=True,
                )
        except AccountGateError as exc:
            if _is_missing_user_error(exc):
                previously_missing = (
                    getattr(record, "last_error", None) == _MISSING_USER_ERROR
                )
                if self._mark_error(record, _MISSING_USER_ERROR):
                    _log_missing_user(
                        record,
                        previously_missing=previously_missing,
                        persisted=True,
                    )
                    return None
                _log_missing_user(
                    record,
                    previously_missing=previously_missing,
                    persisted=False,
                )
            self._mark_error(record, "emby_enforce_failed")
            _log_diagnostic_failure(
                event="account_sync_failed",
                stage=_DIAGNOSTIC_STAGE_ACCOUNT_SYNC,
                record=record,
                exc=exc,
            )
            raise
        except Exception as exc:
            self._mark_error(record, "emby_enforce_failed")
            _log_diagnostic_failure(
                event="account_sync_failed",
                stage=_DIAGNOSTIC_STAGE_ACCOUNT_SYNC,
                record=record,
                exc=exc,
            )
            raise
        if getattr(record, "last_error", None) in {
            "emby_enforce_failed",
            _MISSING_USER_ERROR,
        }:
            self._mark_error(record, None)
        return False

    def run_once(self) -> ReconcileReport:
        checked = enabled = disabled = failed = missing = 0
        try:
            records = self.gates.list_records()
        except Exception:
            logger.exception("[EP115-GATE] list_records_failed")
            report = ReconcileReport(0, 0, 0, 1, 0)
            self.last_run_at = float(self.clock())
            self.last_report = report
            return report

        for record in records:
            checked += 1
            try:
                result = self._reconcile_record(record)
                if result is True:
                    enabled += 1
                elif result is False:
                    disabled += 1
                else:
                    missing += 1
            except Exception:
                failed += 1
                logger.warning(
                    "[EP115-GATE] reconcile_failed emby_id=%s state=%s",
                    record.emby_id[:12],
                    record.state,
                )

        report = ReconcileReport(
            checked,
            enabled,
            disabled,
            failed,
            missing,
        )
        self.last_run_at = float(self.clock())
        self.last_report = report
        logger.info(
            "[EP115-GATE] reconcile_done checked=%d enabled=%d disabled=%d "
            "failed=%d missing=%d",
            report.checked,
            report.enabled,
            report.disabled,
            report.failed,
            report.missing,
        )
        return report

    def run_forever(self) -> None:
        while not self.stop_event.is_set():
            self.run_once()
            if self.stop_event.wait(self.interval_seconds):
                break

    def stop(self) -> None:
        self.stop_event.set()


def install_gate_reconciler(
    app: Any,
    *,
    gates: Any,
    cms: Any,
    account_gate: Any,
    interval_seconds: int,
    notifier: Callable[..., Any] | None = None,
    notification_cooldown_seconds: float = DEFAULT_NOTIFICATION_COOLDOWN_SECONDS,
) -> GateReconciler | None:
    """Install one startup-owned daemon for gated-user policy reconciliation."""

    if gates is None or account_gate is None:
        app.state.ep115_gate_reconciler_status = "unavailable"
        return None
    existing = getattr(app.state, "ep115_gate_reconciler", None)
    if isinstance(existing, GateReconciler):
        return existing

    reconciler = GateReconciler(
        gates=gates,
        cms=cms,
        account_gate=account_gate,
        interval_seconds=interval_seconds,
        notifier=notifier,
        notification_cooldown_seconds=notification_cooldown_seconds,
    )

    def _start() -> None:
        thread = getattr(app.state, "ep115_gate_reconciler_thread", None)
        if isinstance(thread, threading.Thread) and thread.is_alive():
            return
        reconciler.stop_event.clear()
        thread = threading.Thread(
            target=reconciler.run_forever,
            name="ep115-gate-reconciler",
            daemon=True,
        )
        app.state.ep115_gate_reconciler_thread = thread
        app.state.ep115_gate_reconciler_status = "running"
        thread.start()

    def _stop() -> None:
        reconciler.stop()
        thread = getattr(app.state, "ep115_gate_reconciler_thread", None)
        if isinstance(thread, threading.Thread):
            thread.join(timeout=2)
        app.state.ep115_gate_reconciler_status = "stopped"

    router = getattr(app, "router", None)
    original_lifespan = getattr(router, "lifespan_context", None)
    if callable(original_lifespan):
        @asynccontextmanager
        async def _lifespan_context(lifespan_app: Any):
            async with original_lifespan(lifespan_app) as state:
                _start()
                try:
                    yield state
                finally:
                    _stop()

        router.lifespan_context = _lifespan_context
    else:
        async def _startup() -> None:
            _start()

        async def _shutdown() -> None:
            _stop()

        app.add_event_handler("startup", _startup)
        app.add_event_handler("shutdown", _shutdown)
    app.state.ep115_gate_reconciler = reconciler
    app.state.ep115_gate_reconciler_status = "installed"
    return reconciler
