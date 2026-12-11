from __future__ import annotations

from typing import Any

from .dashboard_stats_recovery import UpstreamUnavailable, _strict_json


def fetch_users(stats: Any) -> list[dict[str, Any]]:
    users = _strict_json(stats.media_api.get("/Users", timeout=3), expected=list)
    hidden = stats.cfg.get("hidden_users") or []
    result = []
    for user in users:
        if not isinstance(user, dict) or not user.get("Id") or not isinstance(user.get("Name"), str):
            raise UpstreamUnavailable("invalid user entry")
        result.append({
            "UserId": user["Id"],
            "UserName": user["Name"],
            "IsHidden": user["Id"] in hidden,
        })
    return result


def fetch_libraries(stats: Any) -> list[dict[str, Any]]:
    admin_id = stats.get_admin_user_id()
    if not isinstance(admin_id, str) or not admin_id:
        raise UpstreamUnavailable("admin user unavailable")
    payload = _strict_json(
        stats.media_api.get(f"/Users/{admin_id}/Views", timeout=5), expected=dict
    )
    items = payload.get("Items")
    if not isinstance(items, list):
        raise UpstreamUnavailable("invalid library list")
    result = []
    for item in items:
        if not isinstance(item, dict) or not item.get("Id") or not isinstance(item.get("Name"), str):
            raise UpstreamUnavailable("invalid library entry")
        tags = item.get("ImageTags") or {}
        if not isinstance(tags, dict):
            raise UpstreamUnavailable("invalid library image tags")
        result.append({
            "Id": item["Id"],
            "Name": item["Name"],
            "CollectionType": item.get("CollectionType", "unknown"),
            "ImageTag": str(tags.get("Primary") or "")[:8],
        })
    return result


def install(stats: Any) -> None:
    if getattr(stats, "_ep_dashboard_list_guard", False):
        return
    stats._fetch_users_list = lambda: fetch_users(stats)
    stats._fetch_libraries = lambda: fetch_libraries(stats)
    stats._ep_dashboard_list_guard = True
