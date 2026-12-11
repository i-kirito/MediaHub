from __future__ import annotations

import hashlib
import secrets
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Callable


class BindingSessionError(RuntimeError):
    """Base class for binding-session failures."""


class InvalidBindingToken(BindingSessionError):
    pass


class BindingSessionExpired(BindingSessionError):
    pass


class BindingSessionConsumed(BindingSessionError):
    pass


class BindingSessionCancelled(BindingSessionError):
    pass


class BindingClientMismatch(BindingSessionError):
    pass


class BindingInProgress(BindingSessionError):
    pass


class RateLimitExceeded(BindingSessionError):
    pass


@dataclass(slots=True)
class BindingSession:
    emby_id: str
    username: str
    client_ip: str
    created_at: float
    expires_at: float
    status: str = "ready"
    sid: str | None = None
    qr_context: dict[str, Any] | None = None
    result: dict[str, Any] | None = None
    last_error: str | None = None
    operation: str | None = None
    activation_required: bool = False
    repair_requires_enable: bool = False
    original_policy: dict[str, Any] | None = None
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)


class BindingSessionStore:
    """In-memory, IP-bound, expiring and single-use binding sessions.

    Raw tokens are never stored.  The browser owns the only copy and the store
    indexes sessions by a SHA-256 digest.
    """

    def __init__(
        self,
        ttl_seconds: int = 600,
        rate_window_seconds: int = 60,
        rate_max_requests: int = 30,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._ttl = ttl_seconds
        self._rate_window = rate_window_seconds
        self._rate_max = rate_max_requests
        self._clock = clock
        self._sessions: dict[str, BindingSession] = {}
        self._rate_events: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.RLock()

    @staticmethod
    def _digest(token: str) -> str:
        if not isinstance(token, str) or len(token) < 32:
            raise InvalidBindingToken("invalid binding token")
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    def _check_rate(self, client_ip: str) -> None:
        if not client_ip:
            raise BindingClientMismatch("client identity is unavailable")
        now = self._clock()
        cutoff = now - self._rate_window
        with self._lock:
            events = self._rate_events[client_ip]
            while events and events[0] <= cutoff:
                events.popleft()
            if len(events) >= self._rate_max:
                raise RateLimitExceeded("too many binding requests")
            events.append(now)

    def _purge_expired(self) -> None:
        now = self._clock()
        with self._lock:
            candidates = list(self._sessions.items())
        for digest, session in candidates:
            with session.lock:
                if session.expires_at > now or session.status == "binding":
                    continue
                with self._lock:
                    if self._sessions.get(digest) is session:
                        self._sessions.pop(digest, None)

    def issue(
        self,
        emby_id: str,
        username: str,
        client_ip: str,
        *,
        original_policy: dict[str, Any] | None = None,
        activation_required: bool = False,
        repair_requires_enable: bool = False,
        token: str | None = None,
    ) -> str:
        if not emby_id or not username:
            raise ValueError("emby_id and username are required")
        self._check_rate(client_ip)
        self._purge_expired()
        if token is None:
            token = secrets.token_urlsafe(32)
        elif not isinstance(token, str) or len(token) < 32:
            raise ValueError("token is invalid")
        now = self._clock()
        policy = dict(original_policy) if isinstance(original_policy, dict) else None
        session = BindingSession(
            emby_id=str(emby_id),
            username=str(username),
            client_ip=client_ip,
            created_at=now,
            expires_at=now + self._ttl,
            activation_required=bool(activation_required),
            repair_requires_enable=bool(repair_requires_enable),
            original_policy=policy,
        )
        with self._lock:
            self._sessions[self._digest(token)] = session
        return token

    def _lookup(
        self,
        token: str,
        client_ip: str,
        *,
        touch_rate: bool,
        allow_terminal: bool,
    ) -> BindingSession:
        if touch_rate:
            self._check_rate(client_ip)
        digest = self._digest(token)
        with self._lock:
            session = self._sessions.get(digest)
        if session is None:
            raise InvalidBindingToken("binding token not found")
        with session.lock:
            if not secrets.compare_digest(session.client_ip, client_ip):
                raise BindingClientMismatch("binding token belongs to another client")
            if (
                session.expires_at <= self._clock()
                and session.status != "binding"
            ):
                with self._lock:
                    self._sessions.pop(digest, None)
                raise BindingSessionExpired("binding token expired")
            if not allow_terminal:
                if session.status in {"bound", "activated"}:
                    raise BindingSessionConsumed("binding token already used")
                if session.status == "cancelled":
                    raise BindingSessionCancelled("binding session cancelled")
            return session

    def get(
        self, token: str, client_ip: str, touch_rate: bool = True
    ) -> BindingSession:
        return self._lookup(
            token,
            client_ip,
            touch_rate=touch_rate,
            allow_terminal=False,
        )

    def remaining_ttl(
        self,
        token: str,
        client_ip: str,
    ) -> float:
        """Return the remaining session lifetime on this store's clock."""

        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            return max(0.0, session.expires_at - self._clock())

    def set_qr(
        self, token: str, client_ip: str, qr_context: dict[str, Any]
    ) -> None:
        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            if session.status == "binding":
                raise BindingInProgress("binding is already in progress")
            session.qr_context = dict(qr_context)
            session.status = "qr_pending"
            session.operation = "qr"
            session.last_error = None

    def set_sid(self, token: str, client_ip: str, sid: str | None) -> None:
        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            if session.status == "binding":
                raise BindingInProgress("binding is already in progress")
            text = str(sid or "").strip()
            session.sid = text or None

    def get_qr(
        self, token: str, client_ip: str, touch_rate: bool = False
    ) -> dict[str, Any]:
        session = self.get(token, client_ip, touch_rate=touch_rate)
        with session.lock:
            if not session.qr_context:
                raise InvalidBindingToken("QR binding has not been started")
            return dict(session.qr_context)

    @staticmethod
    def _qr_identity(context: dict[str, Any] | None) -> str | None:
        if not context:
            return None
        value = context.get("_qr_id")
        if value is None:
            value = context.get("uid")
        return str(value) if value is not None and str(value) else None

    @classmethod
    def _same_qr(
        cls,
        current: dict[str, Any] | None,
        expected: dict[str, Any],
    ) -> bool:
        current_id = cls._qr_identity(current)
        expected_id = cls._qr_identity(expected)
        return (
            current_id is not None
            and expected_id is not None
            and secrets.compare_digest(current_id, expected_id)
        )

    def update_qr(
        self, token: str, client_ip: str, updates: dict[str, Any]
    ) -> None:
        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            if (
                session.status != "qr_pending"
                or session.operation != "qr"
                or not self._same_qr(session.qr_context, updates)
            ):
                raise BindingInProgress("QR binding session changed")
            session.qr_context.update(updates)

    def claim_qr_binding(
        self,
        token: str,
        client_ip: str,
        qr_context: dict[str, Any],
    ) -> BindingSession:
        """Atomically claim the exact polled QR before the final CMS bind."""

        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            if (
                session.status != "qr_pending"
                or session.operation != "qr"
                or not self._same_qr(session.qr_context, qr_context)
            ):
                raise BindingInProgress("QR binding session changed")
            session.qr_context = dict(qr_context)
            session.status = "binding"
            session.operation = "qr"
            session.last_error = None
            return session

    def claim_cookie_binding(
        self,
        token: str,
        client_ip: str,
    ) -> tuple[BindingSession, dict[str, Any] | None]:
        """Atomically stop a pending QR and begin one Cookie bind request."""

        session = self.get(token, client_ip, touch_rate=True)
        with session.lock:
            if session.status == "binding":
                raise BindingInProgress("binding is already in progress")
            previous = session.qr_context
            session.qr_context = None
            session.status = "binding"
            session.operation = "cookie"
            session.last_error = None
            return session, previous

    def begin_binding(
        self, token: str, client_ip: str, operation: str
    ) -> BindingSession:
        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            if session.status == "binding":
                raise BindingInProgress("binding is already in progress")
            if session.status == "qr_pending" and operation != "qr":
                raise BindingInProgress("QR binding is still in progress")
            session.status = "binding"
            session.operation = operation
            session.last_error = None
            if operation != "qr":
                session.qr_context = None
            return session

    def fail_binding(
        self,
        token: str,
        client_ip: str,
        message: str,
        operation: str | None = None,
    ) -> bool:
        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            if operation is not None and session.operation != operation:
                return False
            session.status = "failed"
            session.last_error = message[:240]
            if session.operation == "qr":
                session.qr_context = None
            return True

    def fail_qr(
        self,
        token: str,
        client_ip: str,
        qr_context: dict[str, Any],
        message: str,
    ) -> bool:
        """Fail only the QR operation that produced the supplied context."""

        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            if (
                session.status == "binding"
                or session.operation != "qr"
                or not self._same_qr(session.qr_context, qr_context)
            ):
                return False
            session.status = "failed"
            session.last_error = message[:240]
            session.qr_context = None
            return True

    def mark_bound(
        self, token: str, details: dict[str, Any], client_ip: str | None = None
    ) -> None:
        digest = self._digest(token)
        with self._lock:
            session = self._sessions.get(digest)
        if session is None:
            raise InvalidBindingToken("binding token not found")
        effective_client = session.client_ip if client_ip is None else client_ip
        session = self._lookup(
            token,
            effective_client,
            touch_rate=False,
            allow_terminal=False,
        )
        with session.lock:
            session.result = dict(details)
            session.status = "bound"
            session.last_error = None
            session.qr_context = None

    def mark_cms_bound(
        self, token: str, details: dict[str, Any], client_ip: str | None = None
    ) -> None:
        """CMS bind succeeded; Emby account may still be waiting for activation."""

        digest = self._digest(token)
        with self._lock:
            session = self._sessions.get(digest)
        if session is None:
            raise InvalidBindingToken("binding token not found")
        effective_client = session.client_ip if client_ip is None else client_ip
        session = self._lookup(
            token,
            effective_client,
            touch_rate=False,
            allow_terminal=True,
        )
        with session.lock:
            if session.status in {"bound", "activated"}:
                raise BindingSessionConsumed("binding token already used")
            session.result = dict(details)
            session.status = "pending_activation"
            session.last_error = None
            session.qr_context = None

    def mark_activated(self, token: str, client_ip: str | None = None) -> None:
        digest = self._digest(token)
        with self._lock:
            session = self._sessions.get(digest)
        if session is None:
            raise InvalidBindingToken("binding token not found")
        effective_client = session.client_ip if client_ip is None else client_ip
        session = self._lookup(
            token,
            effective_client,
            touch_rate=False,
            allow_terminal=True,
        )
        with session.lock:
            if session.status == "activated":
                return
            if session.status not in {"pending_activation", "binding", "bound"}:
                # Allow activation right after a successful CMS bind path.
                if session.status != "ready":
                    raise BindingInProgress("binding session is not activatable")
            session.status = "activated"
            session.last_error = None
            session.qr_context = None

    def cancel(
        self, token: str, client_ip: str
    ) -> dict[str, Any] | None:
        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            if session.status == "binding":
                raise BindingInProgress("binding is already in progress")
            previous = session.qr_context
            session.status = "cancelled"
            session.qr_context = None
            session.operation = None
            return previous

    def release_qr(
        self,
        token: str,
        client_ip: str,
        expected: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Release QR state without cancelling the overall binding session."""

        session = self.get(token, client_ip, touch_rate=False)
        with session.lock:
            if session.status == "binding":
                raise BindingInProgress("binding is already in progress")
            if expected is not None and not self._same_qr(
                session.qr_context, expected
            ):
                return None
            previous = session.qr_context
            session.qr_context = None
            session.status = "ready"
            session.operation = None
            session.last_error = None
            return previous

    def snapshot(
        self, token: str, client_ip: str, touch_rate: bool = True
    ) -> dict[str, Any]:
        session = self._lookup(
            token,
            client_ip,
            touch_rate=touch_rate,
            allow_terminal=True,
        )
        with session.lock:
            result = {
                "status": session.status,
                # The Telegram hook uses this field to prevent a stale
                # registration token from binding a replacement Emby user.
                "emby_id": session.emby_id,
                "username": session.username,
                "expires_in": max(0, int(session.expires_at - self._clock())),
            }
            if session.operation:
                result["operation"] = session.operation
            if session.status in {"bound", "activated", "pending_activation"} and session.result:
                result["binding"] = {
                    key: session.result[key]
                    for key in ("username", "user_id")
                    if key in session.result
                }
            if session.activation_required:
                result["activation_required"] = True
            if session.status == "failed" and session.last_error:
                result["message"] = session.last_error
            return result
