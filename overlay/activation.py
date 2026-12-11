from __future__ import annotations

import logging
from functools import wraps
from collections.abc import Callable, Mapping
from typing import Any

from .account_gate import EmbyAccountGate
from .cms_client import CMSClient
from .gate_store import (
    ACTIVATED,
    ACTIVATION_FAILED,
    CMS_BOUND_PENDING_ACTIVATION,
    DISABLED_PENDING_BIND,
    GateStore,
)
from .sessions import BindingSessionStore


class BindingActivationError(RuntimeError):
    """A safe activation failure that contains no credentials or CMS data."""


logger = logging.getLogger(__name__)
ActivationAllowed = Callable[[str], bool]


def _fresh_verified_status(cms: CMSClient, emby_id: str) -> Mapping[str, Any]:
    try:
        status = cms.get_binding_status(emby_id)
    except Exception as exc:
        raise BindingActivationError("115 绑定状态无法确认") from exc
    if not isinstance(status, Mapping) or status.get("verified") is not True:
        raise BindingActivationError("115 绑定状态无法确认")
    return status


def _safe_details(details: Mapping[str, Any] | None) -> dict[str, Any]:
    result: dict[str, Any] = {"status": "bound", "verified": True}
    if details:
        if isinstance(details.get("status"), str):
            result["status"] = details["status"]
        if isinstance(details.get("verified"), bool):
            result["verified"] = details["verified"]
    return result


def _mark_bound(sessions: BindingSessionStore, token: str, details: Mapping[str, Any], client_key: str) -> None:
    try:
        sessions.mark_bound(token, dict(details), client_key)
    except TypeError:
        sessions.mark_bound(token, dict(details))


def _mark_cms_bound(sessions: BindingSessionStore, token: str, details: Mapping[str, Any], client_key: str) -> None:
    try:
        sessions.mark_cms_bound(token, dict(details), client_key)
    except TypeError:
        sessions.mark_cms_bound(token, dict(details))


def _mark_activated(sessions: BindingSessionStore, token: str, client_key: str) -> None:
    try:
        sessions.mark_activated(token, client_key)
    except TypeError:
        sessions.mark_activated(token)


def _mark_activation_failed(gates: GateStore, emby_id: str) -> None:
    """Best-effort durable failure marker without hiding the root error."""

    try:
        record = gates.get_by_emby_id(emby_id)
        if record is None or record.state == ACTIVATION_FAILED:
            return
        if record.state == DISABLED_PENDING_BIND:
            gates.transition(emby_id, CMS_BOUND_PENDING_ACTIVATION)
            record = gates.get_by_emby_id(emby_id)
        if record is not None and record.state == CMS_BOUND_PENDING_ACTIVATION:
            gates.transition(emby_id, ACTIVATION_FAILED)
            return
        # ACTIVATED cannot transition backwards. Preserve an explicit error
        # marker if an unexpected implementation commits it too early.
        gates.mark_error(emby_id, "activation_rollback")
    except Exception:
        return


def _disable_after_activation_failure(
    gate: EmbyAccountGate,
    emby_id: str,
    emby_name: str,
) -> bool:
    """Immediately restore the disabled gate and require Emby readback."""

    try:
        gate.set_disabled(emby_id, emby_name, True)
        playback_gate = getattr(gate, "playback_binding_gate", None)
        if playback_gate is not None:
            playback_gate.activation_rollback(emby_id)
    except Exception:
        return False
    return True


def _activation_is_allowed(
    predicate: ActivationAllowed | None,
    emby_id: str,
) -> bool:
    if predicate is None:
        from .community_access import account_can_be_enabled
        predicate = account_can_be_enabled
    try:
        return bool(predicate(emby_id))
    except Exception:
        return False


def _serialize_playback_activation(function):
    @wraps(function)
    def wrapped(**kwargs):
        controller = getattr(kwargs.get("gate"), "playback_binding_gate", None)
        if controller is None:
            return function(**kwargs)
        with controller.operation():
            return function(**kwargs)
    return wrapped


@_serialize_playback_activation
def activate_verified_binding(
    *,
    cms: CMSClient,
    gate: EmbyAccountGate | None,
    gates: GateStore | None,
    sessions: BindingSessionStore,
    token: str,
    client_key: str,
    emby_id: str,
    emby_name: str,
    original_policy: Mapping[str, Any] | None,
    activation_required: bool,
    activation_allowed: ActivationAllowed | None = None,
    details: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Freshly read CMS binding, then activate exactly one Emby user."""

    safe_details = _safe_details(details)

    if not activation_required:
        _mark_bound(sessions, token, safe_details, client_key)
        return safe_details

    _fresh_verified_status(cms, emby_id)

    if gate is None or gates is None or original_policy is None:
        raise BindingActivationError("账号激活信息不可用")

    try:
        record = gates.get_by_emby_id(emby_id)
        if record is None:
            raise BindingActivationError("账号激活信息不可用")
        if record.state in {DISABLED_PENDING_BIND, ACTIVATION_FAILED}:
            gates.transition(emby_id, CMS_BOUND_PENDING_ACTIVATION)
        elif record.state != CMS_BOUND_PENDING_ACTIVATION:
            raise BindingActivationError("账号不在待激活状态")
    except BindingActivationError:
        raise
    except Exception as exc:
        raise BindingActivationError("账号激活状态无法记录") from exc

    # Persist the recoverable "CMS is bound" session state before touching
    # Emby. A failure here must leave the account disabled.
    try:
        _mark_cms_bound(sessions, token, safe_details, client_key)
    except Exception as exc:
        _mark_activation_failed(gates, emby_id)
        raise BindingActivationError("115 已绑定，账号正在等待激活") from exc

    # Recheck mutable admin/expiry policy after the CMS-bound state is durable.
    # A session issued while the account was eligible must not override a later
    # administrator disable or expiry.
    if not _activation_is_allowed(activation_allowed, emby_id):
        raise BindingActivationError("115 已绑定，账号当前不可激活")

    try:
        gate.activate_if_bound(
            emby_id,
            emby_name,
            original_policy,
            {"verified": True},
        )
    except Exception as exc:
        _mark_activation_failed(gates, emby_id)
        raise BindingActivationError("115 已绑定，账号正在等待激活") from exc

    # Emby is enabled at this point. Commit the in-memory terminal state first
    # and the durable gate state last, so any exception can still transition
    # the gate to ACTIVATION_FAILED after disabling Emby again.
    try:
        _mark_activated(sessions, token, client_key)
        gates.transition(emby_id, ACTIVATED)
    except Exception as exc:
        disabled = _disable_after_activation_failure(
            gate,
            emby_id,
            emby_name,
        )
        _mark_activation_failed(gates, emby_id)
        if not disabled:
            raise BindingActivationError(
                "账号激活状态无法确认，请联系管理员"
            ) from exc
        raise BindingActivationError("账号激活状态无法确认") from exc
    return {"status": "activated", "verified": True}


def repair_verified_binding(
    *,
    cms: CMSClient,
    gate: EmbyAccountGate | None,
    gates: GateStore | None,
    sessions: BindingSessionStore,
    token: str,
    client_key: str,
    emby_id: str,
    emby_name: str,
    details: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Enable one legacy gate-disabled account after a verified 115 repair."""

    safe_details = _safe_details(details)
    _fresh_verified_status(cms, emby_id)
    if gate is None or gates is None:
        raise BindingActivationError("账号恢复信息不可用")

    try:
        record = gates.get_by_emby_id(emby_id)
    except Exception as exc:
        raise BindingActivationError("账号恢复状态无法确认") from exc
    original_policy = getattr(record, "original_policy", None)
    if (
        record is None
        or getattr(record, "state", None) != ACTIVATED
        or not isinstance(original_policy, Mapping)
        or original_policy.get("IsDisabled") is not False
    ):
        raise BindingActivationError("账号不在可恢复状态")

    try:
        previous_policy = gate.set_disabled(emby_id, emby_name, False)
    except Exception as exc:
        raise BindingActivationError("115 已绑定，账号恢复失败") from exc

    try:
        _mark_bound(sessions, token, safe_details, client_key)
    except Exception as exc:
        was_disabled = bool(
            isinstance(previous_policy, Mapping)
            and previous_policy.get("IsDisabled") is True
        )
        restored = (
            _disable_after_activation_failure(gate, emby_id, emby_name)
            if was_disabled
            else True
        )
        if not restored:
            raise BindingActivationError(
                "账号恢复状态无法确认，请联系管理员"
            ) from exc
        raise BindingActivationError("115 已绑定，账号恢复失败") from exc

    try:
        gates.mark_error(emby_id, None)
    except Exception:
        # The reconciler clears this diagnostic marker after its next healthy
        # CMS read. Do not undo a verified repair solely for this metadata write.
        logger.warning(
            "[EP115-ACTIVATE] repair_error_clear_failed emby_id=%s",
            emby_id[:12],
        )
    return {"status": "activated", "verified": True}


def retry_activation(
    *,
    cms: CMSClient,
    gate: EmbyAccountGate | None,
    gates: GateStore | None,
    sessions: BindingSessionStore,
    token: str,
    client_key: str,
    activation_allowed: ActivationAllowed | None = None,
) -> dict[str, Any]:
    session = sessions.get(token, client_key, touch_rate=False)
    with session.lock:
        if session.status != "pending_activation":
            raise BindingActivationError("账号不在待激活状态")
        if not session.activation_required or not session.original_policy:
            raise BindingActivationError("账号激活信息不可用")
        values = (
            session.emby_id,
            session.username,
            dict(session.original_policy),
            dict(session.result or {}),
        )
    return activate_verified_binding(
        cms=cms,
        gate=gate,
        gates=gates,
        sessions=sessions,
        token=token,
        client_key=client_key,
        emby_id=values[0],
        emby_name=values[1],
        original_policy=values[2],
        activation_required=True,
        activation_allowed=activation_allowed,
        details=values[3],
    )
