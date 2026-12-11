"""Play-only onboarding gate. Never infer membership from a missing CMS binding."""
from __future__ import annotations

import copy
import fcntl
from contextlib import contextmanager
import json
import os
import re
import sqlite3
import threading
import time
from urllib.parse import parse_qs, urlsplit

import requests
from fastapi import Request
from fastapi.responses import JSONResponse, Response

from .account_gate import AccountGateError
from .community_access import account_can_be_enabled
from .gate_store import PENDING_STATES

PORTAL = str(os.environ.get("EP_USER_PORTAL_URL") or "").strip()
MESSAGE = ("此账号尚未绑定 115，无法播放。请前往用户中心完成绑定后重试：" + PORTAL) if PORTAL else "此账号尚未绑定 115，无法播放。请前往用户中心完成绑定后重试。"
FIELDS = ("EnableMediaPlayback", "EnableContentDownloading")


class PlaybackBindingGate:
    def __init__(self, gates, account_gate, *, eligible=account_can_be_enabled):
        self.gates = gates
        self.account = account_gate
        self.eligible = eligible
        self.path = gates.db_path + ".playback.sqlite3"
        self.lock = threading.RLock()
        self.local = threading.local()
        with self._db() as db:
            db.execute("CREATE TABLE IF NOT EXISTS playback_modes (user_id TEXT PRIMARY KEY, phase TEXT NOT NULL, before_policy TEXT NOT NULL, created_at REAL NOT NULL)")
        os.chmod(self.path, 0o600)

    @contextmanager
    def _db(self):
        db = sqlite3.connect(self.path, timeout=5)
        try:
            with db:
                yield db
        finally:
            db.close()

    @contextmanager
    def operation(self):
        with self.lock:
            if getattr(self.local, "depth", 0):
                yield
                return
            with open(self.path + ".lock", "a") as handle:
                fcntl.flock(handle, fcntl.LOCK_EX)
                self.local.depth = 1
                try:
                    yield
                finally:
                    self.local.depth = 0
                    fcntl.flock(handle, fcntl.LOCK_UN)

    def activation_rollback(self, user_id):
        with self._db() as db:
            db.execute("UPDATE playback_modes SET phase='activation_failed' WHERE user_id=?", (user_id,))

    def mode(self, user_id):
        with self._db() as db:
            row = db.execute("SELECT phase FROM playback_modes WHERE user_id=?", (user_id,)).fetchone()
        return row[0] if row else None

    def pending(self, user_id):
        record = self.gates.get_by_emby_id(user_id)
        return bool(record and record.state in PENDING_STATES)

    def restrict_pending(self, record):
        """Called by the existing reconciler only for durable pending records."""
        with self.operation():
            # Re-read under lock: binding can finish between a reconcile snapshot
            # and this call. Never re-lock an activated account.
            current_record = self.gates.get_by_emby_id(record.emby_id)
            if not current_record or current_record.state not in PENDING_STATES:
                return
            original = current_record.original_policy or {}
            if original.get("IsDisabled") is not False or not self.eligible(record.emby_id):
                self.account.set_disabled(record.emby_id, record.username, True)
                return
            user = self.account._get(record.emby_id)
            _, policy = self.account._validated_user(user, record.emby_id, record.username)
            if policy.get("IsAdministrator"):
                return
            mode = self.mode(record.emby_id)
            # After the initial transition, a later disable belongs to expiry,
            # admin or risk controls. Never silently undo it.
            if mode in ("restricted", "activation_failed") and policy.get("IsDisabled") is True:
                return
            with self._db() as db:
                db.execute("INSERT OR IGNORE INTO playback_modes VALUES (?, 'preparing', ?, ?)", (record.emby_id, json.dumps(policy), time.time()))
            restricted = copy.deepcopy(policy)
            restricted.update(IsDisabled=False, EnableMediaPlayback=False, EnableContentDownloading=False)
            if restricted != policy:
                self.account._post_policy(record.emby_id, restricted)
            _, check = self.account._validated_user(self.account._get(record.emby_id), record.emby_id, record.username)
            if check.get("IsDisabled") is not False or any(check.get(k) is not False for k in FIELDS):
                self.account.set_disabled(record.emby_id, record.username, True)
                raise AccountGateError("待绑定播放权限回读失败", reason_code="disabled_readback_failed")
            with self._db() as db:
                db.execute("UPDATE playback_modes SET phase='restricted' WHERE user_id=?", (record.emby_id,))

    def activate(self, user_id, username, original):
        """Restore only fields owned by this gate; retain unrelated live policy."""
        with self.operation():
            if not self.eligible(user_id):
                raise AccountGateError("账号仍受管理员或到期限制", reason_code="activation_state_invalid")
            _, policy = self.account._validated_user(self.account._get(user_id), user_id, username)
            if policy.get("IsDisabled") is not False and self.mode(user_id) != "activation_failed":
                raise AccountGateError("账号仍受其他禁用限制", reason_code="activation_state_invalid")
            restored = copy.deepcopy(policy)
            restored["IsDisabled"] = False
            for key in FIELDS:
                if key not in original or not isinstance(original[key], bool):
                    raise AccountGateError("原始播放权限无效", reason_code="policy_invalid")
                restored[key] = original[key]
            self.account._post_policy(user_id, restored)
            _, check = self.account._validated_user(self.account._get(user_id), user_id, username)
            if check.get("IsDisabled") is not False or any(check.get(k) != restored[k] for k in FIELDS):
                raise AccountGateError("播放权限恢复未确认", reason_code="enabled_readback_failed")


def _valid_token(value):
    token = str(value).strip()
    if not token or len(token) > 1024 or any(c.isspace() for c in token):
        return None
    return token


def request_tokens(request):
    """Return distinct credentials carried by the request.

    CMS playback URLs can contain its configured ``api_key`` while a client
    also sends an ``X-Emby-Token`` header.  We keep every distinct credential
    so the caller can verify all of them, rather than rejecting the request
    before their identities are checked.
    """
    values = []
    for key in ("x-emby-token", "x-mediabrowser-token"):
        if request.headers.get(key):
            values.append(request.headers[key])
    for key in ("authorization", "x-emby-authorization", "x-mediabrowser-authorization"):
        header = request.headers.get(key, "")
        match = re.search(r'\bToken\s*=\s*"([^"\r\n]+)"', header, re.I)
        if match:
            values.append(match.group(1))
    query = parse_qs(urlsplit(request.headers.get("x-ep115-original-uri", str(request.url))).query)
    for key in ("api_key", "X-Emby-Token", "x-emby-token"):
        values.extend(query.get(key, []))
    tokens = []
    seen = set()
    for value in values:
        token = _valid_token(value)
        if token and token not in seen:
            seen.add(token)
            tokens.append(token)
    return tuple(tokens)


def request_token(request):
    """Return the sole credential for callers that require one token."""
    tokens = request_tokens(request)
    return tokens[0] if len(tokens) == 1 else None


def resolve_active_token_user(token, data_dir="/emby-data"):
    """Resolve an active Emby credential using its read-only authentication DB."""
    # The existing root-owned Unix broker can read Emby's WAL files. The app
    # remains uid 999 and receives only the verified GUID, never database rows.
    if data_dir == "/emby-data":
        from .media_stat import query_identity
        return query_identity(token)
    from .media_stat import auth_identity
    return auth_identity(token, data_dir)["identity"]


def install_playback_gate(app, gates, account_gate, host_getter):
    controller = PlaybackBindingGate(gates, account_gate)
    account_gate.playback_binding_gate = controller

    def guard(request: Request):
        tokens = request_tokens(request)
        headers = {"Cache-Control": "no-store"}
        if not tokens:
            return Response(status_code=401, headers=headers)
        try:
            identities = []
            for token in tokens:
                identity = resolve_active_token_user(token)
                if not identity:
                    return Response(status_code=401, headers=headers)
                identities.append(identity)
            unique_identities = set(identities)
            # Multiple credentials are accepted only when they all resolve to
            # the same ordinary Emby user.  Preserve the existing single
            # service-credential behavior, but never mix or duplicate service
            # credentials with a user request.
            if len(unique_identities) != 1:
                return Response(status_code=401, headers=headers)
            identity = identities[0]
            if len(tokens) > 1 and identity == "service":
                return Response(status_code=401, headers=headers)
            # Every credential was resolved against Emby's active-token DB.
            # Validate one canonical token with Emby for the live policy; the
            # other credentials have already been checked for activity and
            # identity, avoiding an extra Emby request per stream auth check.
            token = tokens[0]
            host = str(host_getter() or "").rstrip("/")
            if not host.startswith(("http://", "https://")):
                raise ValueError("server_unavailable")
            # Validate with Emby after resolving the identity from its token DB.
            # Emby 4.10 does not implement Jellyfin's /Users/Me endpoint.
            path = "/System/Info" if identity == "service" else "/Users/" + identity
            with requests.Session() as session:
                session.trust_env = False
                response = session.get(host + path, headers={"X-Emby-Token": token}, timeout=(2, 4), allow_redirects=False)
            if response.status_code in (401, 403):
                return Response(status_code=401, headers=headers)
            response.raise_for_status()
            if identity == "service":
                return JSONResponse({"AllowPlayback": True}, headers=headers)
            user = response.json()
            user_id = str(user.get("Id") or "")
            if user_id != identity:
                raise ValueError("identity_missing")
            if controller.pending(user_id):
                return JSONResponse({"Title": "无法播放：请先绑定 115", "Message": MESSAGE, "Code": "EP115_BINDING_REQUIRED", "BindingUrl": PORTAL}, status_code=403, headers=headers)
            return JSONResponse({"AllowPlayback": (user.get("Policy") or {}).get("EnableMediaPlayback") is True}, headers=headers)
        except Exception:
            return JSONResponse({"Title": "播放状态暂不可用", "Message": "暂时无法核对播放权限，请稍后重试。"}, status_code=503, headers=headers)

    app.add_api_route("/api/115-playback-guard", guard, methods=["GET"], include_in_schema=False)
    return controller
