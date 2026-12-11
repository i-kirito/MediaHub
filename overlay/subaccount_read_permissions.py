import json

from fastapi import HTTPException, Request


def _require_any_permission(request: Request, permissions, action="view"):
    """Keep admin validation; allow only explicitly authorized, active local subaccounts."""
    from app.core import deps
    from app.routers import auth

    required = {permissions} if isinstance(permissions, str) else set(permissions)
    user = deps.get_current_user(request)
    if user is None:
        raise HTTPException(status_code=401, detail="未登录")
    if user.role == "admin":
        return deps.require_admin(request)
    if user.role != "sub_admin" or user.auth_type != "local":
        raise HTTPException(status_code=403, detail="无此页面权限")

    # Read persisted authorization on every request: stale sessions must not retain
    # revoked access, and changing a form option must never grant access by itself.
    try:
        row = auth.query_db(
            "SELECT is_enabled, role, permissions FROM local_users WHERE id = ?",
            (user.user_id,), one=True,
        )
        if not row or not row["is_enabled"] or row["role"] != "sub_admin":
            raise HTTPException(status_code=403, detail="账号不可用或角色已变更，请重新登录")
        persisted_permissions = row["permissions"]
        if isinstance(persisted_permissions, str):
            persisted_permissions = json.loads(persisted_permissions)
        if not isinstance(persisted_permissions, list) or not all(isinstance(p, str) for p in persisted_permissions):
            raise HTTPException(status_code=403, detail="无此页面权限")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=403, detail="无法确认此页面权限") from None

    allowed = "all" in persisted_permissions or bool(required.intersection(persisted_permissions))
    allowed = allowed or any(f"{page}:{action}" in persisted_permissions for page in required)
    if action == "view":
        allowed = allowed or any(f"{page}:{kind}" in persisted_permissions
                                 for page in required for kind in ("edit", "delete"))
    if not allowed:
        raise HTTPException(status_code=403, detail="无此页面权限")
    user.permissions = list(persisted_permissions)
    # The existing layout/navigation reads this copy; refresh it only after the
    # authoritative database check succeeds. Persistent permissions are never changed.
    request.session["user"] = {**request.session.get("user", {}), "permissions": list(persisted_permissions)}
    return user


def _require_permission(request: Request, permission, action="view"):
    return _require_any_permission(request, {permission}, action)


def require_requests_read(request: Request):
    return _require_permission(request, "requests_admin")


def require_gaps_read(request: Request):
    return _require_permission(request, "gaps")


def require_gaps_manage(request: Request):
    """Allow reversible missing-item actions for accounts with the gaps page."""
    return _require_permission(request, "gaps", "edit")


def require_library_search(request: Request):
    return _require_any_permission(request, {"content", "gaps"})


def require_dashboard_refresh(request: Request):
    """Allow the dashboard media-library refresh for dashboard-enabled accounts."""
    return _require_permission(request, "dashboard", "edit")


def require_hdhive_search(request: Request):
    return _require_permission(request, "gaps")


def require_gaps_hdhive(request: Request):
    """Allow the gaps permission to use the scoped HDHive search/transfer flow."""
    return _require_permission(request, "gaps")


def require_gaps_transfer(request: Request):
    return _require_permission(request, "gaps", "edit")


def require_gaps_quick_import(request: Request):
    """Allow the gaps page scope to import 115 shares through the durable queue."""
    return _require_permission(request, "gaps")


def install(app):
    from app.core.deps import require_admin
    request_paths = {
        "/api/manage/requests", "/api/manage/requests/badge",
        "/api/manage/requests/posters",
        "/api/manage/requests/poster/{media_type}/{tmdb_id}",
        "/api/manage/requests/{tmdb_id}/{season}/events",
    }
    gaps_paths = {
        "/api/gaps/poster/{item_id}", "/api/gaps/scan/progress",
        "/api/gaps/libraries", "/api/gaps/series/{series_id}/episodes",
        "/api/gaps/auto-fill", "/api/gaps/ignores",
    }
    gaps_refresh_paths = {
        "/api/gaps/refresh_series",
        "/api/gaps/scan/series/{series_id}",
        "/api/gaps/scan/start", "/api/gaps/scan/stop",
    }
    gaps_status_paths = {
        "/api/gaps/scan/verify",
    }
    # Ignoring is deliberately reversible through the ignore list. Keep the
    # destructive "彻底删除" endpoints administrator-only.
    gaps_manage_paths = {
        "/api/gaps/ignore",
        "/api/gaps/ignore/series",
        "/api/gaps/ignore/batch_series",
        "/api/gaps/unignore",
        "/api/gaps/unignore/batch",
    }
    dashboard_refresh_paths = {"/api/proxy/clear_cache"}
    search_guards = {
        ("/api/library/search", frozenset({"GET"})): require_library_search,
        ("/api/plugins/hdhive/search", frozenset({"POST"})): require_hdhive_search,
        ("/api/gaps/115/folders", frozenset({"GET"})): require_gaps_hdhive,
        ("/api/gaps/search_hdhive", frozenset({"POST"})): require_gaps_hdhive,
        ("/api/gaps/hdhive_file_preview", frozenset({"POST"})): require_gaps_hdhive,
        ("/api/gaps/download_hdhive", frozenset({"POST"})): require_gaps_transfer,
    }
    count = 0
    seen = set()
    native = []
    expected = (request_paths | gaps_paths | gaps_refresh_paths | gaps_status_paths |
                gaps_manage_paths | dashboard_refresh_paths | {key[0] for key in search_guards})
    # Plugin routes may be registered lazily in 1.3.82. All core routes are mandatory.
    expected.discard("/api/plugins/hdhive/search")
    for route in app.routes:
        methods = frozenset(getattr(route, "methods", set()))
        guard = search_guards.get((route.path, methods))
        if guard is None and methods == {"GET"}:
            guard = (require_requests_read if route.path in request_paths else
                     require_gaps_read if route.path in gaps_paths else None)
        if guard is None and methods == {"POST"} and route.path in gaps_refresh_paths:
            guard = require_gaps_manage
        if guard is None and methods == {"POST"} and route.path in gaps_status_paths:
            guard = require_gaps_read
        if guard is None and methods == {"POST"} and route.path in gaps_manage_paths:
            guard = require_gaps_manage
        if guard is None and methods == {"POST"} and route.path in dashboard_refresh_paths:
            guard = require_dashboard_refresh
        if guard is None:
            continue
        protected = False
        for dependency in route.dependant.dependencies:
            if dependency.call is require_admin:
                dependency.call = guard
                count += 1
                protected = True
            elif dependency.call.__module__ == "app.core.deps" and dependency.call.__name__ == "_check":
                closure = dict(zip(dependency.call.__code__.co_freevars,
                                   (c.cell_contents for c in dependency.call.__closure__ or ())))
                if route.path != "/api/gaps/115/folders" or closure != {"page": "gaps", "action": "view"}:
                    raise RuntimeError(f"Unexpected native scoped guard: {route.path}: {closure}")
                # Preserve the native action guard rather than downgrading it.
                native.append(route.path)
                protected = True
        if not protected:
            raise RuntimeError(f"Scoped route has no recognized guard: {route.path}")
        seen.add(route.path)
    if expected - seen:
        raise RuntimeError(f"Missing scoped permission routes: {sorted(expected - seen)}")
    app.state.scoped_permission_merge = {"local": count, "native": native}
