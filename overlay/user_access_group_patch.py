"""Add full-library versus partial-library access grouping to user management."""

from __future__ import annotations

from collections.abc import Mapping
from functools import wraps
from typing import Any

FULL_ACCESS_FILTER = "full_access"
PARTIAL_ACCESS_FILTER = "partial_access"
FREE_REQUEST_FILTER = "free_request"
ACCESS_FILTERS = {FULL_ACCESS_FILTER, PARTIAL_ACCESS_FILTER, FREE_REQUEST_FILTER}


def has_full_library_access(user: Mapping[str, Any]) -> bool:
    """Treat Emby's explicit all-libraries flag as the full-access policy."""

    return user.get("EnableAllFolders") is True


def has_free_request(user: Mapping[str, Any]) -> bool:
    """Match users who have been granted the free-request permission."""

    value = user.get("req_free")
    if isinstance(value, bool):
        return value
    try:
        return int(value) == 1
    except (TypeError, ValueError):
        return False


def _decorate_snapshot(snapshot: Any) -> dict[str, Any]:
    result = snapshot
    if not isinstance(result, Mapping):
        return result  # type: ignore[return-value]

    items = result.get("items")
    if not isinstance(items, list):
        return dict(result)

    full_access = sum(
        1 for item in items if isinstance(item, Mapping) and has_full_library_access(item)
    )
    stats = result.get("stats")
    stats = dict(stats) if isinstance(stats, Mapping) else {}
    stats["full_access"] = full_access
    stats["partial_access"] = max(0, len(items) - full_access)
    stats["free_request"] = sum(
        1 for item in items if isinstance(item, Mapping) and has_free_request(item)
    )

    decorated = dict(result)
    decorated["stats"] = stats
    return decorated


def install(module: Any | None = None) -> bool:
    """Patch the vendor snapshot and filter helpers without changing bytecode."""

    if module is None:
        from app.routers import users as module  # type: ignore[no-redef]

    if getattr(module, "_ep_user_access_group_patch", False):
        return True

    original_snapshot = getattr(module, "_build_manage_users_snapshot", None)
    original_filter = getattr(module, "_filter_manage_users", None)
    if not callable(original_snapshot) or not callable(original_filter):
        return False

    @wraps(original_snapshot)
    def snapshot(*args: Any, **kwargs: Any) -> Any:
        return _decorate_snapshot(original_snapshot(*args, **kwargs))

    @wraps(original_filter)
    def filtered(
        final_list: list[dict[str, Any]],
        search_text: str,
        user_filter: str,
        sort: str,
        selected_tags: list[str],
    ) -> list[dict[str, Any]]:
        if user_filter not in ACCESS_FILTERS:
            return original_filter(final_list, search_text, user_filter, sort, selected_tags)

        base = original_filter(final_list, search_text, "all", sort, selected_tags)
        if user_filter == FREE_REQUEST_FILTER:
            return [
                item
                for item in base
                if isinstance(item, Mapping) and has_free_request(item)
            ]

        want_full = user_filter == FULL_ACCESS_FILTER
        return [
            item
            for item in base
            if isinstance(item, Mapping)
            and has_full_library_access(item) is want_full
        ]

    module._build_manage_users_snapshot = snapshot
    module._filter_manage_users = filtered
    module._ep_user_access_group_patch = True
    return True
