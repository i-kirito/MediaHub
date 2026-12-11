from __future__ import annotations

import base64
import binascii
import io
import math
import re
import secrets
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping

import requests

from .clients import client_by_id, client_by_legacy_app
from .config import Settings


class CMSClientError(RuntimeError):
    """A deliberately non-sensitive CMS/115 integration error."""


class CMSTransientError(CMSClientError):
    """A temporary CMS transport/status failure that is safe to retry later."""


class CMSAuthenticationError(CMSClientError):
    pass


class CMSConflictError(CMSClientError):
    pass


class QRBusyError(CMSClientError):
    pass


class QRExpiredError(CMSClientError):
    pass


class QRNotReadyError(CMSClientError):
    pass


@dataclass(frozen=True, slots=True)
class Account115:
    id: int
    user_id: str
    username: str
    last_update_time: str


def _optional_string(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


_MOBILE_NUMBER_RE = re.compile(
    r"(?<!\d)(?:(?:\+?86|0086)[\s-]*)?1[3-9](?:[\s-]*\d){9}(?!\d)"
)


def mask_115_username(username: str) -> str:
    text = str(username or "").strip()

    def replace(match: re.Match[str]) -> str:
        digits = "".join(character for character in match.group(0) if character.isdigit())
        mobile = digits[-11:]
        return f"{mobile[:3]}****{mobile[-4:]}"

    return _MOBILE_NUMBER_RE.sub(replace, text)


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def qr_expires_in(
    context: Mapping[str, Any],
    *,
    clock: Callable[[], float] = time.monotonic,
) -> int:
    """Return the remaining lifetime of a QR context in whole seconds."""

    try:
        expires_at = float(context.get("_expires_at"))
        now = float(clock())
    except (AttributeError, TypeError, ValueError, OverflowError):
        return 0
    if not math.isfinite(expires_at) or not math.isfinite(now):
        return 0
    return max(0, int(expires_at - now))


def _items_from(payload: Any) -> list[Mapping[str, Any]]:
    """Handle CMS' paged and unpaged response envelopes."""
    value: Any = payload
    for key in ("data", "result"):
        candidate = _mapping(value).get(key)
        if candidate is not None:
            value = candidate
            break
    if isinstance(value, list):
        return [item for item in value if isinstance(item, Mapping)]
    envelope = _mapping(value)
    for key in ("items", "list", "rows", "records"):
        items = envelope.get(key)
        if isinstance(items, list):
            return [item for item in items if isinstance(item, Mapping)]
    return []


class CMSClient:
    """Small synchronous CMS client.

    It intentionally does not log request/response bodies.  Authentication,
    115 cookies and QR session parameters live only inside the process.
    """

    _qr_state_lock = threading.Lock()
    _binding_state_lock = threading.Lock()
    _cookie_operation_lock = threading.Lock()
    _active_qr_id: str | None = None
    _active_qr_started_at: float = 0.0
    _active_qr_expires_at: float = 0.0
    _active_qr_claim_token: str | None = None
    _active_operation: str | None = None
    _account_cache_ttl_seconds = 30.0
    _overview_cache_soft_ttl_seconds = 15.0

    def __init__(
        self,
        settings: Settings,
        *,
        session: requests.Session | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.settings = settings
        self._session = session or requests.Session()
        self._clock = clock or (lambda: time.monotonic())
        self._token: str | None = None
        self._auth_lock = threading.RLock()
        self._accounts_cache_lock = threading.Lock()
        self._accounts_cache: tuple[Account115, ...] | None = None
        self._accounts_cache_at = 0.0
        self._overview_cache_lock = threading.Lock()
        self._overview_soft_cache: tuple[dict[str, Any], ...] | None = None
        self._overview_soft_cache_at = 0.0
        self._overview_hard_cache: tuple[dict[str, Any], ...] | None = None
        self._overview_refreshing = False
        self._overview_cache_generation = 0

    def _url(self, path: str) -> str:
        return f"{self.settings.cms_base_url}/{path.lstrip('/')}"

    @staticmethod
    def _json(response: requests.Response, operation: str) -> Mapping[str, Any]:
        try:
            payload = response.json()
        except (ValueError, requests.exceptions.JSONDecodeError) as exc:
            raise CMSClientError(f"{operation} returned an invalid response") from exc
        if not isinstance(payload, Mapping):
            raise CMSClientError(f"{operation} returned an invalid response")
        return payload

    @staticmethod
    def _assert_api_success(
        payload: Mapping[str, Any], operation: str
    ) -> Mapping[str, Any]:
        code = payload.get("code")
        if code is not None and str(code) not in {"0", "200"}:
            raise CMSClientError(f"{operation} was rejected by CMS")
        return payload

    def _login(self) -> None:
        with self._auth_lock:
            try:
                response = self._session.post(
                    self._url("/api/auth/login"),
                    json={
                        "username": self.settings.cms_username,
                        "password": self.settings.cms_password,
                    },
                    timeout=self.settings.request_timeout_seconds,
                )
            except requests.RequestException as exc:
                raise CMSTransientError("CMS login is unavailable") from exc
            if response.status_code != 200:
                if response.status_code in {408, 425, 429} or response.status_code >= 500:
                    raise CMSTransientError("CMS login is unavailable")
                raise CMSAuthenticationError("CMS login failed")
            payload = self._assert_api_success(
                self._json(response, "CMS login"), "CMS login"
            )
            token = _mapping(payload.get("data")).get("token")
            if not isinstance(token, str) or not token:
                raise CMSAuthenticationError("CMS login returned no token")
            self._token = token

    def _request(
        self,
        method: str,
        path: str,
        operation: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Mapping[str, Any] | None = None,
        allow_api_errors: bool = False,
    ) -> Mapping[str, Any]:
        if not self._token:
            self._login()
        for attempt in range(2):
            try:
                response = self._session.request(
                    method,
                    self._url(path),
                    params=params,
                    json=json,
                    headers={"Authorization": f"Bearer {self._token}"},
                    timeout=self.settings.request_timeout_seconds,
                )
            except requests.RequestException as exc:
                raise CMSTransientError(f"{operation} is unavailable") from exc
            if response.status_code == 401 and attempt == 0:
                self._token = None
                self._login()
                continue
            if response.status_code != 200:
                if response.status_code in {408, 425, 429} or response.status_code >= 500:
                    raise CMSTransientError(f"{operation} is unavailable")
                raise CMSClientError(f"{operation} failed")
            payload = self._json(response, operation)
            return payload if allow_api_errors else self._assert_api_success(payload, operation)
        raise CMSAuthenticationError("CMS authentication expired")

    def _list_accounts(
        self,
        *,
        user_id: str | None = None,
        allow_stale: bool = False,
    ) -> list[Account115]:
        cached: tuple[Account115, ...] | None
        cached_at: float
        with self._accounts_cache_lock:
            cached = self._accounts_cache
            cached_at = self._accounts_cache_at
        if (
            allow_stale
            and cached is not None
            and max(0.0, self._clock() - cached_at)
            <= self._account_cache_ttl_seconds
        ):
            accounts = list(cached)
            if user_id is not None:
                accounts = [
                    account
                    for account in accounts
                    if account.user_id == str(user_id)
                ]
            return accounts

        accounts: list[Account115] = []
        page = 1
        try:
            while True:
                payload = self._request(
                    "GET",
                    "/api/account_115/list",
                    "115 account query",
                    params={"type": 3, "page": page, "page_size": 1000},
                )
                page_items = _items_from(payload)
                for item in page_items:
                    raw_id = item.get("id")
                    raw_user_id = item.get("user_id")
                    username = item.get("username")
                    try:
                        account_id = int(raw_id)
                    except (TypeError, ValueError):
                        continue
                    if raw_user_id is None or username is None:
                        continue
                    account = Account115(
                        id=account_id,
                        user_id=str(raw_user_id),
                        username=str(username),
                        last_update_time=str(item.get("last_update_time") or ""),
                    )
                    accounts.append(account)
                if len(page_items) < 1000:
                    break
                page += 1
        except CMSClientError:
            if not allow_stale or cached is None:
                raise
            accounts = list(cached)
        else:
            with self._accounts_cache_lock:
                self._accounts_cache = tuple(accounts)
                self._accounts_cache_at = self._clock()
        if user_id is not None:
            accounts = [
                account for account in accounts if account.user_id == str(user_id)
            ]
        return accounts

    def check_account_login_info(self, bind_id: int) -> dict[str, Any]:
        """Mirror CMS console "状态检查" via /api/cloud/login_info.

        Read-only: never clears or rewrites Emby/115 binding relationships.
        """

        try:
            bind_id_int = int(bind_id)
        except (TypeError, ValueError) as exc:
            raise CMSClientError("invalid 115 account id") from exc
        try:
            payload = self._request(
                "GET",
                "/api/cloud/login_info",
                "115 account status check",
                # Current CMS console uses bind_id. The id parameter is ignored
                # by this server and can return the shared primary account,
                # incorrectly making every user's stale credential look valid.
                params={"bind_id": bind_id_int},
                allow_api_errors=True,
            )
        except CMSTransientError:
            # Transport pressure is not evidence that the 115 account is invalid.
            # Let the status endpoint return a retryable error without changing
            # playback policy.
            raise
        except CMSAuthenticationError as exc:
            raise CMSTransientError(
                "CMS authentication is temporarily unavailable"
            ) from exc
        except CMSClientError as exc:
            # An unavailable endpoint or malformed response is not an expired CK.
            raise CMSTransientError("115 account status is unavailable") from exc
        from .cms_binding_health import classify_login_info
        state = classify_login_info(payload)
        if state != "valid":
            return {
                "ok": False if state == "expired" else None,
                "bind_id": bind_id_int,
                "message": "115 登录凭证已失效" if state == "expired" else "115 状态暂未确认，请稍后重试",
            }
        data = _mapping(payload.get("data"))
        username = _optional_string(
            data.get("user_name") or data.get("username")
        )
        size_used = _optional_string(data.get("size_used"))
        size_total = _optional_string(data.get("size_total"))
        capacity = None
        if size_used and size_total:
            capacity = f"{size_used} / {size_total}"
        message = f"{username or '当前账号'} 可用"
        if capacity:
            message = f"{message}，容量：{capacity}"
        return {
            "ok": True,
            "bind_id": bind_id_int,
            "username": username,
            "size_used": size_used,
            "size_total": size_total,
            "capacity": capacity,
            "message": message,
        }

    def _resolve_placeholder_account(
        self, *, exclude_ids: set[int] | None = None
    ) -> Account115 | None:
        exclude = exclude_ids or set()
        preferred = getattr(self.settings, "placeholder_account_id", None)
        if preferred is None:
            return None
        preferred_id = int(preferred)
        if preferred_id in exclude:
            return None
        accounts = self._list_accounts()
        for account in accounts:
            if account.id == preferred_id:
                return account
        return None

    def apply_placeholder_binding(
        self,
        emby_id: str,
        *,
        cid: str | None = None,
        exclude_account_id: int | None = None,
    ) -> dict[str, Any]:
        """Rebind Emby user to a stable playback 小号 after personal verify."""

        del cid  # personal CID is intentionally not transferred to placeholder.
        if not getattr(self.settings, "placeholder_bind_enabled", True):
            return {"placeholder_applied": False, "reason": "disabled"}
        # Require explicit placeholder id to avoid surprising rebinds in tests/prod.
        preferred = getattr(self.settings, "placeholder_account_id", None)
        if preferred is None:
            return {"placeholder_applied": False, "reason": "not_configured"}
        exclude: set[int] = set()
        if exclude_account_id is not None:
            try:
                exclude.add(int(exclude_account_id))
            except (TypeError, ValueError):
                pass
        try:
            placeholder = self._resolve_placeholder_account(exclude_ids=exclude)
            if placeholder is None:
                return {"placeholder_applied": False, "reason": "no_placeholder"}
            # Playback placeholder usually does not need the personal CID.
            result = self._bind_and_verify(placeholder, emby_id, cid=None)
        except Exception:
            return {"placeholder_applied": False, "reason": "placeholder_failed"}
        return {
            "placeholder_applied": True,
            "bind_id": result.get("bind_id"),
            "username": result.get("username"),
            "user_id": result.get("user_id"),
            "cid": None,
            "verified": True,
        }


    def _list_emby_users(self, emby_id: str) -> list[Mapping[str, Any]]:
        payload = self._request(
            "GET",
            "/api/emby/users",
            "Emby binding query",
            params={"page": 1, "page_size": 1000, "keyword": emby_id},
        )
        return [
            item
            for item in _items_from(payload)
            if str(item.get("emby_id") or "") == emby_id
        ]

    @staticmethod
    def _binding_client(row: Mapping[str, Any]) -> tuple[str | None, str | None]:
        """Resolve a client only through the public configured client table."""

        candidates: list[tuple[str, str]] = []
        for key in (
            "client_id",
            "bind_client_id",
            "client",
            "bind_client",
            "app",
            "client_app",
            "cookie_type",
        ):
            value = row.get(key)
            if isinstance(value, Mapping):
                value = value.get("id", value.get("app"))
            value = _optional_string(value)
            if value:
                candidates.append((key, value))

        resolved: dict[str, tuple[str, str]] = {}
        for source, value in candidates:
            try:
                client = client_by_id(value)
            except Exception:
                try:
                    client = client_by_legacy_app(value)
                except Exception:
                    continue
            resolved[client.id] = (source, client.label)
        if len(resolved) > 1:
            raise CMSConflictError("CMS binding has conflicting client metadata")
        if not resolved:
            return None, None
        client_id, (_, label) = next(iter(resolved.items()))
        return client_id, label

    def _resolve_binding_status(self, emby_id: str) -> dict[str, Any]:
        """Resolve one exact Emby binding while retaining internal join keys."""

        if not isinstance(emby_id, str) or not emby_id:
            raise CMSConflictError("invalid Emby binding target")
        rows = self._list_emby_users(emby_id)
        if len(rows) > 1:
            raise CMSConflictError("multiple CMS bindings matched this Emby user")

        empty = {
            "bound": False,
            "emby_id": emby_id,
            "115_user_id": None,
            "115_user_name": None,
            "115_bind_id": None,
            "client_id": None,
            "client_label": None,
            "sid": None,
            "account_ok": None,
            "account_status": "unbound",
            "account_message": None,
            "is_placeholder": False,
            "verified": False,
        }
        if not rows:
            return empty

        row = rows[0]
        raw_bind_id = row.get("bind_115_id")
        raw_bind_name = _optional_string(row.get("bind_115_username"))
        bind_id_text = _optional_string(raw_bind_id)
        if bind_id_text in {None, "0"} and raw_bind_name is None:
            return empty
        if bind_id_text in {None, "0"} or raw_bind_name is None:
            raise CMSConflictError("CMS binding row is incomplete")
        try:
            bind_id = int(bind_id_text)
        except (TypeError, ValueError) as exc:
            raise CMSConflictError("CMS binding id is invalid") from exc

        try:
            accounts = [
                account
                for account in self._list_accounts(allow_stale=True)
                if account.id == bind_id
            ]
        except CMSClientError:
            accounts = []
        # Sticky bind: even if the 115 account row is missing/mismatched/invalid,
        # keep reporting bound so CMS will not fall back to the main account path.
        if len(accounts) == 1:
            account = accounts[0]
            username = account.username
            user_id = account.user_id
            account_id = account.id
        else:
            username = raw_bind_name
            user_id = ""
            account_id = bind_id
        client_id, client_label = self._binding_client(row)
        preferred = getattr(self.settings, "placeholder_account_id", None)
        is_placeholder = preferred is not None and account_id == int(preferred)
        return {
            "bound": True,
            "emby_id": emby_id,
            "115_user_id": user_id,
            "115_user_name": username,
            "115_bind_id": account_id,
            "client_id": client_id,
            "client_label": client_label,
            "sid": _optional_string(row.get("bind_115_cid")),
            "account_ok": None,
            "account_status": "unknown",
            "account_message": None,
            "is_placeholder": bool(is_placeholder),
            "verified": True,
        }

    def get_binding_status(
        self, emby_id: str, *, check_account: bool = False
    ) -> dict[str, Any]:
        """Resolve one exact Emby binding with a display-safe result."""

        status = self._resolve_binding_status(emby_id)
        cid = status.get("sid") if status["bound"] else None
        account_ok = None
        account_status = "unbound"
        account_message = None
        if status["bound"]:
            account_status = "unknown"
            bind_id = status.get("115_bind_id")
            if check_account and bind_id is not None:
                info = self.check_account_login_info(int(bind_id))
                account_ok = info.get("ok") if isinstance(info.get("ok"), bool) else None
                account_status = "unknown" if account_ok is None else ("ok" if account_ok else "invalid")
                account_message = _optional_string(info.get("message")) or (
                    "115 账号可用" if account_ok else "115 账号状态异常"
                )
        return {
            "bound": bool(status["bound"]),
            "115_user_name": (
                mask_115_username(status["115_user_name"])
                if status["bound"] and status["115_user_name"] is not None
                else None
            ),
            "115_bind_id": status.get("115_bind_id") if status["bound"] else None,
            "client_label": status["client_label"] if status["bound"] else None,
            "cid": cid,
            "sid": cid,  # backward-compatible alias
            "account_ok": account_ok,
            "account_status": account_status,
            "account_message": account_message,
            "is_placeholder": bool(status.get("is_placeholder"))
            if status["bound"]
            else False,
            "verified": bool(status["verified"]) if status["bound"] else False,
        }

    def update_binding_cid(self, emby_id: str, cid: str | None) -> dict[str, Any]:
        """Update CID for an already-bound Emby user without redoing QR/Cookie."""

        status = self._resolve_binding_status(emby_id)
        if not status.get("bound"):
            raise CMSClientError("当前账号尚未绑定 115，无法单独保存 CID")
        rows = self._list_emby_users(emby_id)
        if len(rows) != 1:
            raise CMSConflictError("CMS binding row is ambiguous")
        raw_bind_id = rows[0].get("bind_115_id")
        raw_bind_name = _optional_string(rows[0].get("bind_115_username"))
        try:
            bind_id = int(str(raw_bind_id))
        except (TypeError, ValueError) as exc:
            raise CMSConflictError("CMS binding id is invalid") from exc
        if not raw_bind_name:
            raise CMSConflictError("CMS binding username is missing")

        # Prefer canonical account metadata when available.
        matches = [item for item in self._list_accounts() if item.id == bind_id]
        if len(matches) == 1:
            account = matches[0]
        else:
            account = Account115(
                id=bind_id,
                user_id=str(status.get("115_user_id") or ""),
                username=raw_bind_name,
                last_update_time="",
            )
        return self._bind_and_verify(account, emby_id, cid=cid)

    def unbind_115(self, emby_id: str) -> dict[str, Any]:
        """Remove one exact Emby user's 115 binding.

        CMS console "删除绑定" is ``bind_115_account`` with ``bind_id`` 0:
        the 115 account row is left intact and only the Emby relationship is
        cleared.  Never call this from tests without a mock CMS.
        """

        if not isinstance(emby_id, str) or not emby_id:
            raise CMSConflictError("invalid Emby binding target")
        rows = self._list_emby_users(emby_id)
        if len(rows) > 1:
            raise CMSConflictError("multiple CMS bindings matched this Emby user")
        if not rows:
            return {"unbound": True, "already_unbound": True}
        bind_id_text = _optional_string(rows[0].get("bind_115_id"))
        bind_name = _optional_string(rows[0].get("bind_115_username"))
        bind_cid = _optional_string(rows[0].get("bind_115_cid")) or ""
        if bind_id_text in {None, "", "0"} and bind_name is None:
            return {"unbound": True, "already_unbound": True}

        self._request(
            "POST",
            "/api/account_115/bind_115_account",
            "115 account unbinding",
            json={
                "bind_id": 0,
                "bind_username": "",
                "emby_id": emby_id,
                "cid": bind_cid,
            },
        )
        matches = self._list_emby_users(emby_id)
        if len(matches) != 1:
            raise CMSConflictError("CMS binding row is ambiguous")
        remaining = _optional_string(matches[0].get("bind_115_id"))
        if remaining not in {None, "", "0"}:
            raise CMSClientError("CMS unbinding verification failed")
        self._update_cached_overview_row(matches[0])
        return {"unbound": True, "verified": True}

    @staticmethod
    def _copy_overview_snapshot(
        snapshot: tuple[dict[str, Any], ...],
    ) -> list[dict[str, Any]]:
        return [dict(row) for row in snapshot]

    def _overview_row_from_emby(
        self, item: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        emby_id = _optional_string(item.get("emby_id"))
        if not emby_id:
            return None
        bind_id_text = _optional_string(item.get("bind_115_id"))
        bind_name = _optional_string(item.get("bind_115_username"))
        sid = _optional_string(item.get("bind_115_cid"))
        bound = bool(bind_id_text not in {None, "0"} and bind_name is not None)
        username = mask_115_username(bind_name) if bound and bind_name else None
        return {
            "emby_id": emby_id,
            "bound": bound,
            "115_user_name": username if bound else None,
            "cid": sid if bound else None,
            "sid": sid if bound else None,  # backward-compatible alias
            "has_cid": bool(sid) if bound else False,
            "has_sid": bool(sid) if bound else False,
            "client_label": self._binding_client(item)[1] if bound else None,
            "account_status": "unknown" if bound else "unbound",
            "account_ok": None,
            "is_placeholder": False,
        }

    def _fetch_binding_overview(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        page = 1
        while page <= 100:
            payload = self._request(
                "GET",
                "/api/emby/users",
                "Emby binding overview query",
                params={"page": page, "page_size": 200},
            )
            page_items = _items_from(payload)
            for item in page_items:
                row = self._overview_row_from_emby(item)
                if row is not None:
                    rows.append(row)
            if len(page_items) < 200:
                break
            page += 1
        return rows

    def _store_overview_snapshot(
        self,
        rows: list[dict[str, Any]],
        *,
        generation: int | None = None,
    ) -> bool:
        snapshot = tuple(dict(row) for row in rows)
        now = self._clock()
        with self._overview_cache_lock:
            if (
                generation is not None
                and generation != self._overview_cache_generation
            ):
                return False
            self._overview_soft_cache = snapshot
            self._overview_soft_cache_at = now
            self._overview_hard_cache = snapshot
        return True

    def _invalidate_overview_cache(self) -> None:
        with self._overview_cache_lock:
            self._overview_cache_generation += 1
            self._overview_soft_cache = None
            self._overview_soft_cache_at = 0.0
            self._overview_hard_cache = None

    def _refresh_binding_overview(self, generation: int) -> None:
        try:
            rows = self._fetch_binding_overview()
        except CMSClientError:
            # Preserve the last successful hard snapshot. A blocked CMS endpoint
            # must not make the whole admin user table wait or turn blank.
            pass
        else:
            self._store_overview_snapshot(rows, generation=generation)
        finally:
            with self._overview_cache_lock:
                self._overview_refreshing = False

    def _start_overview_refresh(self, generation: int) -> None:
        thread = threading.Thread(
            target=self._refresh_binding_overview,
            args=(generation,),
            name="ep115-overview-refresh",
            daemon=True,
        )
        try:
            thread.start()
        except RuntimeError:
            with self._overview_cache_lock:
                self._overview_refreshing = False

    def _update_cached_overview_row(self, item: Mapping[str, Any]) -> None:
        """Write through a CMS-verified bind/CID row into existing snapshots."""

        try:
            row = self._overview_row_from_emby(item)
        except CMSClientError:
            # Cache maintenance must never turn an already-confirmed CMS write
            # into a user-visible binding failure.
            self._invalidate_overview_cache()
            return
        if row is None:
            return
        emby_id = row["emby_id"]
        now = self._clock()

        def replace(
            snapshot: tuple[dict[str, Any], ...] | None,
        ) -> tuple[dict[str, Any], ...] | None:
            if snapshot is None:
                return None
            updated = [dict(cached) for cached in snapshot]
            for index, cached in enumerate(updated):
                if cached.get("emby_id") == emby_id:
                    updated[index] = dict(row)
                    break
            else:
                updated.append(dict(row))
            return tuple(updated)

        with self._overview_cache_lock:
            # A refresh that started before this confirmed write must not put its
            # older snapshot back after the bind/CID update.
            self._overview_cache_generation += 1
            self._overview_soft_cache = replace(self._overview_soft_cache)
            self._overview_hard_cache = replace(self._overview_hard_cache)
            if self._overview_soft_cache is not None:
                self._overview_soft_cache_at = now

    def list_binding_overview(self) -> list[dict[str, Any]]:
        """Return a stale-while-revalidate 115/CID overview for admin tables."""

        start_refresh = False
        refresh_generation = 0
        now = self._clock()
        with self._overview_cache_lock:
            soft = self._overview_soft_cache
            if (
                soft is not None
                and max(0.0, now - self._overview_soft_cache_at)
                <= self._overview_cache_soft_ttl_seconds
            ):
                return self._copy_overview_snapshot(soft)

            hard = self._overview_hard_cache
            if hard is not None and not self._overview_refreshing:
                self._overview_refreshing = True
                refresh_generation = self._overview_cache_generation
                start_refresh = True
            hard_result = (
                self._copy_overview_snapshot(hard)
                if hard is not None
                else None
            )

        if hard_result is not None:
            if start_refresh:
                self._start_overview_refresh(refresh_generation)
            return hard_result

        # The first request has no safe snapshot and therefore fetches once
        # synchronously. Later requests never wait for a refresh.
        try:
            rows = self._fetch_binding_overview()
        except CMSClientError:
            # A concurrent successful fetch may have populated the hard cache.
            with self._overview_cache_lock:
                hard = self._overview_hard_cache
                if hard is not None:
                    return self._copy_overview_snapshot(hard)
            raise
        self._store_overview_snapshot(rows)
        return [dict(row) for row in rows]

    @staticmethod
    def _decode_qr_image(value: Any) -> tuple[bytes | None, str | None]:
        if not isinstance(value, str) or not value:
            return None, None
        encoded = value
        mime = "image/png"
        if value.startswith("data:image/") and "," in value:
            header, encoded = value.split(",", 1)
            mime = header[5:].split(";", 1)[0] or mime
        try:
            return base64.b64decode(encoded, validate=True), mime
        except (binascii.Error, ValueError):
            return None, None

    def _qr_image(self, qr_value: Any) -> tuple[bytes | None, str | None]:
        image_bytes, mime = self._decode_qr_image(qr_value)
        if image_bytes is not None:
            return image_bytes, mime
        if (
            not isinstance(qr_value, str)
            or not qr_value
            or len(qr_value) > 2048
            or any(ord(character) < 32 for character in qr_value)
        ):
            return None, None
        try:
            import qrcode

            image = qrcode.make(qr_value)
            output = io.BytesIO()
            image.save(output, format="PNG")
            return output.getvalue(), "image/png"
        except (ImportError, OSError, ValueError):
            return None, None

    @classmethod
    def _expire_stale_qr_locked(cls, now: float) -> None:
        # Only unclaimed reservations auto-expire. Claimed final binds are owned
        # by an in-flight completion and must not be silently dropped.
        if (
            cls._active_qr_id is not None
            and cls._active_qr_claim_token is None
            and now >= cls._active_qr_expires_at
        ):
            cls._active_qr_id = None
            cls._active_qr_started_at = 0.0
            cls._active_qr_expires_at = 0.0
            cls._active_qr_claim_token = None

    def start_qr(
        self,
        app: str,
        *,
        ttl_seconds: float | None = None,
    ) -> dict[str, Any]:
        if app not in self.settings.qr_devices:
            raise CMSClientError("unsupported QR device")
        qr_id = secrets.token_urlsafe(12)
        now = self._clock()
        try:
            requested_ttl = (
                float(self.settings.session_ttl_seconds)
                if ttl_seconds is None
                else float(ttl_seconds)
            )
        except (TypeError, ValueError) as exc:
            raise CMSClientError("invalid QR reservation lifetime") from exc
        if not math.isfinite(requested_ttl) or requested_ttl <= 0:
            raise QRExpiredError("binding session has expired")
        reservation_deadline = now + min(
            requested_ttl,
            float(self.settings.session_ttl_seconds),
        )
        with self._binding_state_lock:
            self._expire_stale_qr_locked(now)
            if self.__class__._active_operation == "cookie":
                raise QRBusyError("another binding is in progress")
            if self._active_qr_id is not None:
                # Take over abandoned/unclaimed QR reservations. This happens when a
                # browser tab closes after qr/start without a successful cancel, and
                # prevents the UI from getting stuck on "正在生成二维码…".
                if self.__class__._active_qr_claim_token is None:
                    self.__class__._active_qr_id = None
                    self.__class__._active_qr_started_at = 0.0
                    self.__class__._active_qr_expires_at = 0.0
                    self.__class__._active_qr_claim_token = None
                else:
                    raise QRBusyError("another QR binding is in progress")
            self.__class__._active_qr_id = qr_id
            self.__class__._active_qr_started_at = now
            self.__class__._active_qr_expires_at = reservation_deadline
            self.__class__._active_qr_claim_token = None
        reservation_held = True
        try:
            before = self._list_accounts()
            payload = self._request(
                "GET", "/api/cloud/qrcode", "115 QR creation"
            )
            data = _mapping(payload.get("data"))
            uid = data.get("uid")
            qr_time = data.get("time")
            sign = data.get("sign")
            qrcode = data.get("qrcode")
            if not all(value is not None and str(value) for value in (uid, qr_time, sign)):
                raise CMSClientError("CMS returned an incomplete QR session")
            image_bytes, image_mime = self._qr_image(qrcode)
            if image_bytes is None:
                raise CMSClientError("CMS returned no usable QR image")
            context = {
                "uid": str(uid),
                "time": str(qr_time),
                "sign": str(sign),
                "app": app,
                "image_bytes": image_bytes,
                "image_mime": image_mime,
                "before": {
                    account.id: {
                        "user_id": account.user_id,
                        "username": account.username,
                        "last_update_time": account.last_update_time,
                    }
                    for account in before
                },
                "_qr_lock_held": True,
                "_qr_id": qr_id,
                "_started_at": now,
                "_expires_at": reservation_deadline,
                "_ready": False,
            }
            if self._clock() >= reservation_deadline:
                raise QRExpiredError("binding session has expired")
            reservation_held = False
            return context
        finally:
            if reservation_held:
                self._release_qr({"_qr_lock_held": True, "_qr_id": qr_id})

    def claim_qr(self, context: dict[str, Any]) -> None:
        """Transfer the global QR reservation to one final-binding owner."""

        if not context.get("_qr_lock_held"):
            raise QRExpiredError("QR session is no longer active")
        qr_id = str(context.get("_qr_id") or "")
        if not qr_id:
            raise QRExpiredError("QR session is no longer active")
        with self._binding_state_lock:
            if self._active_qr_id != qr_id:
                raise QRExpiredError("QR session is no longer active")
            current_claim = self.__class__._active_qr_claim_token
            context_claim = context.get("_qr_claim_token")
            if current_claim is not None:
                if (
                    isinstance(context_claim, str)
                    and secrets.compare_digest(current_claim, context_claim)
                ):
                    return
                raise QRBusyError("QR binding is already being completed")
            claim_token = secrets.token_urlsafe(12)
            self.__class__._active_qr_claim_token = claim_token
            context["_qr_claim_token"] = claim_token

    def _release_qr(self, context: dict[str, Any]) -> None:
        if context.pop("_qr_lock_held", False):
            qr_id = context.get("_qr_id")
            claim_token = context.pop("_qr_claim_token", None)
            with self._binding_state_lock:
                if self._active_qr_id == qr_id:
                    active_claim = self.__class__._active_qr_claim_token
                    if active_claim is not None and (
                        not isinstance(claim_token, str)
                        or not secrets.compare_digest(
                            active_claim, claim_token
                        )
                    ):
                        return
                    self.__class__._active_qr_id = None
                    self.__class__._active_qr_started_at = 0.0
                    self.__class__._active_qr_expires_at = 0.0
                    self.__class__._active_qr_claim_token = None

    def cancel_qr(self, context: dict[str, Any]) -> None:
        self._release_qr(context)

    def poll_qr(self, context: dict[str, Any]) -> dict[str, Any]:
        if not context.get("_qr_lock_held"):
            raise QRExpiredError("QR session is no longer active")
        # Polling only observes CMS state.  The caller that atomically changes
        # its binding-session state owns cancellation; otherwise a stale
        # concurrent poll could release another request's final bind.
        try:
            payload = self._request(
                "POST",
                "/api/cloud/check_qrcode",
                "115 QR status query",
                json={
                    "uid": context["uid"],
                    "time": context["time"],
                    "sign": context["sign"],
                },
            )
        except CMSTransientError:
            # Transport pressure and upstream 5xx/429 responses are safe to
            # retry without releasing the live QR reservation.
            raise
        except CMSAuthenticationError as exc:
            # A refresh/login race is recoverable on the next poll, just like
            # other transient CMS transport failures.
            raise CMSTransientError(
                "115 QR status query is temporarily unavailable"
            ) from exc
        raw_status = _mapping(payload.get("data")).get("status")
        try:
            status = int(raw_status)
        except (TypeError, ValueError):
            raise CMSClientError("CMS returned an invalid QR status")
        if status in (0, 1):
            return {"status": "pending", "scanned": status == 1}
        if status == 2:
            context["_ready"] = True
            return {"status": "ready"}
        raise CMSClientError("CMS returned an invalid QR status")

    @staticmethod
    def _select_qr_account(
        before: Mapping[int, Mapping[str, Any]], after: list[Account115]
    ) -> Account115:
        new_accounts = [account for account in after if account.id not in before]
        if len(new_accounts) == 1:
            return new_accounts[0]
        if len(new_accounts) > 1:
            raise CMSConflictError("multiple new 115 accounts were detected")

        updated = [
            account
            for account in after
            if account.id in before
            and (
                account.user_id != str(before[account.id].get("user_id") or "")
                or account.username
                != str(before[account.id].get("username") or "")
                or account.last_update_time
                != str(before[account.id].get("last_update_time") or "")
            )
        ]
        if len(updated) == 1:
            return updated[0]
        if not updated:
            raise CMSConflictError("the scanned 115 account could not be identified")
        raise CMSConflictError("multiple updated 115 accounts were detected")

    @staticmethod
    def _prefer_existing_account_for_user(
        selected: Account115,
        *,
        before: Mapping[int, Mapping[str, Any]],
        after: list[Account115],
    ) -> tuple[Account115, list[int]]:
        """Choose the stable CMS row to keep for one 115 user_id.

        CMS QR finalization often inserts a fresh row even when the same 115
        user already exists. Keep the pre-existing/oldest row and treat the
        rest as replaceable duplicates.
        """

        same_user = [
            account
            for account in after
            if account.user_id == selected.user_id and str(account.user_id or "")
        ]
        if len(same_user) <= 1:
            return selected, []

        before_ids = set(before)
        preexisting = [account for account in same_user if account.id in before_ids]
        if preexisting:
            keep = sorted(preexisting, key=lambda account: account.id)[0]
        else:
            keep = sorted(same_user, key=lambda account: account.id)[0]
        duplicates = [account.id for account in same_user if account.id != keep.id]
        return keep, duplicates

    def _get_account_record(self, account_id: int) -> Mapping[str, Any]:
        try:
            account_id_int = int(account_id)
        except (TypeError, ValueError) as exc:
            raise CMSClientError("invalid 115 account id") from exc
        payload = self._request(
            "GET",
            "/api/account_115/get",
            "115 account detail",
            params={"id": account_id_int},
        )
        data = _mapping(payload.get("data"))
        if not data:
            raise CMSClientError("CMS returned no 115 account detail")
        return data

    def _replace_account_credentials(
        self,
        keep: Account115,
        source: Account115,
        *,
        app: str,
    ) -> None:
        """Copy the freshly scanned credentials onto the kept CMS account."""

        detail = self._get_account_record(source.id)
        cookie = _optional_string(detail.get("cookie"))
        username = (
            _optional_string(keep.username)
            or _optional_string(detail.get("username"))
            or source.username
        )
        user_id = (
            _optional_string(keep.user_id)
            or _optional_string(detail.get("user_id"))
            or source.user_id
        )
        cookie_type = (
            _optional_string(app)
            or _optional_string(detail.get("cookie_type"))
            or "web"
        )
        body: dict[str, Any] = {
            "id": keep.id,
            "user_id": user_id,
            "username": username,
            "cookie_type": cookie_type,
            "type": 3,
            "status": 1,
        }
        if cookie:
            body["cookie"] = cookie
        self._request(
            "POST",
            "/api/account_115/update",
            "115 account replacement",
            json=body,
        )

    def _delete_account_ids(self, account_ids: list[int]) -> None:
        """Best-effort CMS cleanup for duplicate 115 account rows."""

        ids: list[int] = []
        for raw in account_ids:
            try:
                value = int(raw)
            except (TypeError, ValueError):
                continue
            if value > 0 and value not in ids:
                ids.append(value)
        if not ids:
            return
        self._request(
            "POST",
            "/api/account_115/delete",
            "115 account cleanup",
            json={"ids": ids},
        )

    def _resolve_qr_account_for_bind(
        self,
        *,
        selected: Account115,
        before: Mapping[int, Mapping[str, Any]],
        after: list[Account115],
        app: str,
    ) -> Account115:
        """Replace into the existing CMS account when QR created a duplicate."""

        keep, duplicate_ids = self._prefer_existing_account_for_user(
            selected,
            before=before,
            after=after,
        )
        if keep.id != selected.id:
            # True replace: write the new scan credentials onto the old row,
            # then remove the QR-created duplicate row(s).
            self._replace_account_credentials(keep, selected, app=app)
            to_delete = [selected.id] + [
                account_id for account_id in duplicate_ids if account_id != selected.id
            ]
            try:
                self._delete_account_ids(to_delete)
            except CMSClientError:
                pass
            return keep
        if duplicate_ids:
            try:
                self._delete_account_ids(duplicate_ids)
            except CMSClientError:
                pass
        return keep

    def _bind_and_verify(
        self,
        account: Account115,
        emby_id: str,
        *,
        cid: str | None = None,
    ) -> dict[str, Any]:
        sid = _optional_string(cid) or ""
        self._request(
            "POST",
            "/api/account_115/bind_115_account",
            "115 account binding",
            json={
                "bind_id": account.id,
                "bind_username": account.username,
                "emby_id": emby_id,
                "cid": sid,
            },
        )
        matches = self._list_emby_users(emby_id)
        verified = [
            row
            for row in matches
            if str(row.get("bind_115_id") or "") == str(account.id)
            and str(row.get("bind_115_username") or "") == account.username
        ]
        if len(verified) != 1:
            raise CMSClientError("CMS binding verification failed")
        if sid:
            saved = _optional_string(verified[0].get("bind_115_cid"))
            if saved != sid:
                raise CMSClientError("CMS CID binding verification failed")
        self._update_cached_overview_row(verified[0])
        result = {
            "bind_id": account.id,
            "user_id": account.user_id,
            "username": account.username,
            "verified": True,
        }
        if sid:
            result["cid"] = sid
            result["sid"] = sid
        return result

    def complete_qr(
        self,
        context: dict[str, Any],
        emby_id: str,
        *,
        cid: str | None = None,
    ) -> dict[str, Any]:
        if not context.get("_qr_lock_held"):
            raise QRExpiredError("QR session is no longer active")
        if not context.get("_ready"):
            raise QRNotReadyError("QR scan has not been confirmed")
        self.claim_qr(context)
        try:
            # CMS console "重新登录" is the same bind_app call with bind_id set to
            # the existing account row. That refreshes credentials / switches the
            # client app on the original CMS account instead of creating a new one.
            bind_payload: dict[str, Any] = {
                "uid": context["uid"],
                "app": context["app"],
                "bind_type": 3,
            }
            relogin_bind_id = context.get("relogin_bind_id")
            if relogin_bind_id is not None:
                try:
                    bind_payload["bind_id"] = int(relogin_bind_id)
                except (TypeError, ValueError) as exc:
                    raise CMSClientError("invalid re-login account id") from exc
            self._request(
                "POST",
                "/api/cloud/bind_app",
                "115 QR sign-in",
                json=bind_payload,
            )
            before = context.get("before", {})
            if not isinstance(before, Mapping):
                before = {}
            after_accounts = self._list_accounts()
            if "bind_id" in bind_payload:
                matched = [
                    account
                    for account in after_accounts
                    if account.id == bind_payload["bind_id"]
                ]
                if len(matched) != 1:
                    raise CMSConflictError(
                        "re-login target 115 account could not be identified"
                    )
                account = matched[0]
            else:
                selected = self._select_qr_account(before, after_accounts)
                account = self._resolve_qr_account_for_bind(
                    selected=selected,
                    before=before,
                    after=after_accounts,
                    app=str(context.get("app") or ""),
                )
            verified = self._bind_and_verify(account, emby_id, cid=cid)
            placeholder = self.apply_placeholder_binding(
                emby_id,
                exclude_account_id=account.id,
            )
            if placeholder.get("placeholder_applied"):
                verified = dict(verified)
                verified.update(
                    {
                        "placeholder_applied": True,
                        "playback_bind_id": placeholder.get("bind_id"),
                        "playback_username": placeholder.get("username"),
                        "bind_id": placeholder.get("bind_id"),
                        "user_id": placeholder.get("user_id"),
                        "username": placeholder.get("username"),
                    }
                )
                # Playback placeholder bind should not keep personal CID.
                verified.pop("cid", None)
                verified.pop("sid", None)
            return verified
        finally:
            self._release_qr(context)

    def _validate_cookie(self, cookie: str, app: str) -> tuple[str, str]:
        if app not in self.settings.cookie_devices:
            raise CMSClientError("unsupported cookie device")
        if not isinstance(cookie, str) or not cookie.strip():
            raise CMSClientError("115 cookie is required")
        try:
            response = requests.get(
                "https://my.115.com/?ct=ajax&ac=nav",
                headers={
                    "Cookie": cookie.strip(),
                    "User-Agent": "Mozilla/5.0 EmbyPulse-115-Binding/1.0",
                    "Accept": "application/json",
                },
                timeout=self.settings.request_timeout_seconds,
            )
        except requests.RequestException as exc:
            raise CMSClientError("115 cookie validation is unavailable") from exc
        if response.status_code != 200:
            raise CMSClientError("115 cookie is invalid")
        payload = self._json(response, "115 cookie validation")
        if payload.get("state") is not True:
            raise CMSClientError("115 cookie is invalid")
        data = _mapping(payload.get("data"))
        user_id = data.get("user_id")
        username = data.get("user_name")
        if user_id is None or not str(user_id) or username is None or not str(username):
            raise CMSClientError("115 cookie validation returned no account")
        return str(user_id), str(username)

    def bind_cookie(
        self,
        cookie: str,
        app: str,
        emby_id: str,
        *,
        cid: str | None = None,
    ) -> dict[str, Any]:
        if not self._cookie_operation_lock.acquire(blocking=False):
            raise QRBusyError("another binding is in progress")
        with self._binding_state_lock:
            self._expire_stale_qr_locked(self._clock())
            if self._active_qr_id is not None:
                self._cookie_operation_lock.release()
                raise QRBusyError("another QR binding is in progress")
            self.__class__._active_operation = "cookie"
        try:
            user_id, username = self._validate_cookie(cookie, app)
            all_accounts = self._list_accounts()
            by_user_id = [account for account in all_accounts if account.user_id == user_id]
            by_username = [
                account for account in all_accounts if account.username == username
            ]
            identity_rows = {account.id: account for account in by_user_id + by_username}
            if len(identity_rows) > 1:
                raise CMSConflictError("conflicting 115 accounts exist in CMS")
            existing = list(identity_rows.values())

            body: dict[str, Any] = {
                "user_id": user_id,
                "username": username,
                "cookie_type": app,
                "cookie": cookie.strip(),
                "type": 3,
                "status": 1,
            }
            if existing:
                body["id"] = existing[0].id
                self._request(
                    "POST",
                    "/api/account_115/update",
                    "115 account update",
                    json=body,
                )
            else:
                self._request(
                    "POST",
                    "/api/account_115/add",
                    "115 account addition",
                    json=body,
                )

        # Do not retain or return the add/update response: CMS may echo cookies.
            refreshed = self._list_accounts()
            matching = [
                account
                for account in refreshed
                if account.user_id == user_id and account.username == username
            ]
            if len(matching) != 1:
                raise CMSConflictError("the CMS 115 account could not be identified")
            personal = matching[0]
            verified = self._bind_and_verify(personal, emby_id, cid=cid)
            placeholder = self.apply_placeholder_binding(
                emby_id,
                exclude_account_id=personal.id,
            )
            if placeholder.get("placeholder_applied"):
                verified = dict(verified)
                verified.update(
                    {
                        "placeholder_applied": True,
                        "playback_bind_id": placeholder.get("bind_id"),
                        "playback_username": placeholder.get("username"),
                        "bind_id": placeholder.get("bind_id"),
                        "user_id": placeholder.get("user_id"),
                        "username": placeholder.get("username"),
                    }
                )
                verified.pop("cid", None)
                verified.pop("sid", None)
            return verified
        finally:
            with self._binding_state_lock:
                if self.__class__._active_operation == "cookie":
                    self.__class__._active_operation = None
            self._cookie_operation_lock.release()
