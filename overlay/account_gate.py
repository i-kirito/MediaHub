from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any
from urllib.parse import quote


ACCOUNT_GATE_REASON_CODES = frozenset(
    {
        "read_failed",
        "write_failed",
        "invalid_response",
        "identity_mismatch",
        "policy_invalid",
        "disabled_readback_failed",
        "enabled_readback_failed",
        "activation_state_invalid",
        "binding_unverified",
        "unknown",
    }
)


def _validated_http_status(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 100 <= value <= 599 else None


def _validated_reason_code(value: Any) -> str:
    if isinstance(value, str) and value in ACCOUNT_GATE_REASON_CODES:
        return value
    return "unknown"


def _response_http_status(response: Any) -> int | None:
    try:
        value = getattr(response, "status_code", None)
    except Exception:
        return None
    return _validated_http_status(value)


class AccountGateError(RuntimeError):
    """A safe, non-sensitive account activation failure."""

    def __init__(
        self,
        message: str,
        *,
        status_code: Any = None,
        reason_code: Any = "unknown",
    ) -> None:
        super().__init__(message)
        self.status_code = _validated_http_status(status_code)
        self.reason_code = _validated_reason_code(reason_code)


class EmbyAccountGate:
    """Disable new accounts until a verified 115 bind can activate them."""

    def __init__(self, media_api: Any) -> None:
        self.media_api = media_api

    def _get(self, user_id: str) -> Mapping[str, Any]:
        try:
            try:
                response = self.media_api.get(
                    f"/Users/{quote(user_id, safe='')}", timeout=5
                )
            except TypeError:
                response = self.media_api.get(
                    f"/Users/{quote(user_id, safe='')}"
                )
        except Exception as exc:
            raise AccountGateError(
                "Emby 用户读取失败",
                reason_code="read_failed",
            ) from exc
        status_code = _response_http_status(response)
        if status_code != 200:
            raise AccountGateError(
                "Emby 用户读取失败",
                status_code=status_code,
                reason_code="read_failed",
            )
        try:
            payload = response.json()
        except Exception as exc:
            raise AccountGateError(
                "Emby 用户响应无效",
                reason_code="invalid_response",
            ) from exc
        if not isinstance(payload, Mapping):
            raise AccountGateError(
                "Emby 用户响应无效",
                reason_code="invalid_response",
            )
        return payload

    def _post_policy(self, user_id: str, policy: Mapping[str, Any]) -> None:
        try:
            body = copy.deepcopy(dict(policy))
        except Exception as exc:
            raise AccountGateError(
                "Emby 用户策略更新失败",
                reason_code="policy_invalid",
            ) from exc
        try:
            try:
                response = self.media_api.post(
                    f"/Users/{quote(user_id, safe='')}/Policy",
                    json=body,
                    timeout=5,
                )
            except TypeError:
                response = self.media_api.post(
                    f"/Users/{quote(user_id, safe='')}/Policy",
                    json=body,
                )
        except Exception as exc:
            raise AccountGateError(
                "Emby 用户策略更新失败",
                reason_code="write_failed",
            ) from exc
        status_code = _response_http_status(response)
        if status_code not in {200, 204}:
            raise AccountGateError(
                "Emby 用户策略更新失败",
                status_code=status_code,
                reason_code="write_failed",
            )

    @staticmethod
    def _validated_user(
        payload: Mapping[str, Any], user_id: str, expected_name: str
    ) -> tuple[str, dict[str, Any]]:
        if not isinstance(payload, Mapping):
            raise AccountGateError(
                "Emby 用户响应无效",
                reason_code="invalid_response",
            )
        actual_id = payload.get("Id", payload.get("id"))
        actual_name = str(payload.get("Name", payload.get("name")) or "").strip()
        policy = payload.get("Policy", payload.get("policy"))
        if (
            str(actual_id or "") != user_id
            or not expected_name
            or actual_name != expected_name
        ):
            raise AccountGateError(
                "Emby 用户身份或策略校验失败",
                reason_code="identity_mismatch",
            )
        if not isinstance(policy, Mapping):
            raise AccountGateError(
                "Emby 用户身份或策略校验失败",
                reason_code="policy_invalid",
            )
        try:
            validated_policy = copy.deepcopy(dict(policy))
        except Exception as exc:
            raise AccountGateError(
                "Emby 用户身份或策略校验失败",
                reason_code="policy_invalid",
            ) from exc
        return actual_name, validated_policy

    def disable_new_user(self, user_id: str, expected_name: str) -> dict[str, Any]:
        payload = self._get(user_id)
        _, original_policy = self._validated_user(payload, user_id, expected_name)
        disabled_policy = copy.deepcopy(original_policy)
        disabled_policy["IsDisabled"] = True
        self._post_policy(user_id, disabled_policy)
        readback = self._get(user_id)
        _, readback_policy = self._validated_user(readback, user_id, expected_name)
        if readback_policy.get("IsDisabled") is not True:
            raise AccountGateError(
                "Emby 用户禁用状态未确认",
                reason_code="disabled_readback_failed",
            )
        return original_policy

    def activate_user(
        self, user_id: str, expected_name: str, original_policy: Mapping[str, Any]
    ) -> None:
        playback_gate = getattr(self, "playback_binding_gate", None)
        if playback_gate is not None and playback_gate.mode(user_id):
            playback_gate.activate(user_id, expected_name, original_policy)
            return
        current = self._get(user_id)
        _, current_policy = self._validated_user(current, user_id, expected_name)
        if current_policy.get("IsDisabled") is not True:
            raise AccountGateError(
                "Emby 用户仍未处于待激活状态",
                reason_code="activation_state_invalid",
            )
        try:
            restored_policy = copy.deepcopy(dict(original_policy))
        except Exception as exc:
            raise AccountGateError(
                "Emby 用户策略更新失败",
                reason_code="policy_invalid",
            ) from exc
        restored_policy["IsDisabled"] = False
        self._post_policy(user_id, restored_policy)
        readback = self._get(user_id)
        _, readback_policy = self._validated_user(readback, user_id, expected_name)
        if readback_policy.get("IsDisabled") is not False:
            raise AccountGateError(
                "Emby 用户启用状态未确认",
                reason_code="enabled_readback_failed",
            )

    def activate_if_bound(
        self,
        user_id: str,
        expected_name: str,
        original_policy: Mapping[str, Any],
        cms_status: Mapping[str, Any],
    ) -> None:
        if not bool(cms_status.get("verified")):
            raise AccountGateError(
                "115 绑定尚未完成精确确认",
                reason_code="binding_unverified",
            )
        self.activate_user(user_id, expected_name, original_policy)


    def set_disabled(self, user_id: str, expected_name: str, disabled: bool) -> dict[str, Any]:
        """Set Emby IsDisabled while preserving the rest of policy."""

        payload = self._get(user_id)
        _, current_policy = self._validated_user(payload, user_id, expected_name)
        next_policy = copy.deepcopy(current_policy)
        next_policy["IsDisabled"] = bool(disabled)
        if current_policy.get("IsDisabled") is bool(disabled):
            return current_policy
        self._post_policy(user_id, next_policy)
        readback = self._get(user_id)
        _, readback_policy = self._validated_user(readback, user_id, expected_name)
        if bool(readback_policy.get("IsDisabled")) is not bool(disabled):
            raise AccountGateError(
                "Emby 播放权限状态未确认",
                reason_code=(
                    "disabled_readback_failed"
                    if disabled
                    else "enabled_readback_failed"
                ),
            )
        return current_policy

    def enforce_playback_by_115(
        self,
        user_id: str,
        expected_name: str,
        *,
        allow_playback: bool,
    ) -> dict[str, Any]:
        """Compatibility helper for the pending onboarding gate.

        Activated users must not call this method merely because a later 115
        health check fails. Their media request will fail naturally when the
        bound credential is unavailable, while the Emby policy remains intact.
        """

        # allow_playback True => ensure enabled; False => ensure disabled.
        previous = self.set_disabled(user_id, expected_name, disabled=not allow_playback)
        return {
            "user_id": user_id,
            "allow_playback": bool(allow_playback),
            "disabled": (not allow_playback),
            "previous_IsDisabled": bool(previous.get("IsDisabled")),
        }
