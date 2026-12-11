"""Grant an explicit local-subaccount permission for request approvals/actions."""

from __future__ import annotations

from fastapi import Request

from .subaccount_read_permissions import _require_permission


PERMISSION = "requests_approve"
REQUEST_APPROVAL_ROUTE_METHODS = {
    "/api/manage/requests/{tmdb_id}/{season}/quick-import-approve": frozenset(
        {"POST"}
    ),
    "/api/manage/requests/{tmdb_id}/{season}/quick-approval-status": frozenset(
        {"GET"}
    ),
    "/api/manage/requests/action": frozenset({"POST"}),
    "/api/manage/requests/batch": frozenset({"POST"}),
}


def register_permission() -> None:
    """Keep the new permission in the existing local-user catalog."""
    from app.routers import auth

    if PERMISSION not in auth.ALL_PERMISSIONS:
        auth.ALL_PERMISSIONS.append(PERMISSION)


def require_requests_approve(request: Request):
    """Allow administrators or active local subaccounts granted this scope."""
    return _require_permission(request, PERMISSION, "edit")


def _replace_dependencies(dependant, original, replacement) -> int:
    count = 0
    for dependency in dependant.dependencies:
        if dependency.call is original:
            dependency.call = replacement
            count += 1
        count += _replace_dependencies(dependency, original, replacement)
    return count


def _is_approval_route(route) -> bool:
    """Match each known path only for the method it actually exposes."""
    methods = {
        str(method).upper()
        for method in (getattr(route, "methods", None) or ())
    }
    allowed = REQUEST_APPROVAL_ROUTE_METHODS.get(
        str(getattr(route, "path", "") or "")
    )
    return bool(allowed and methods & allowed)


def install(app) -> int:
    """Protect request mutation endpoints while leaving read endpoints unchanged."""
    if getattr(app.state, "subaccount_request_permissions", False):
        return 0

    from app.core.deps import require_admin

    register_permission()
    replaced = 0
    for route in app.routes:
        if not _is_approval_route(route):
            continue
        replaced += _replace_dependencies(
            route.dependant, require_admin, require_requests_approve
        )

    # The quick-import approval route has both a router-level and endpoint-level
    # guard; its GET status route, action, and batch each have one dependency.
    if replaced != 5:
        raise RuntimeError(
            f"Unexpected request approval dependency count: {replaced}"
        )
    app.state.subaccount_request_permissions = True
    return replaced

