"""Register the local Refiner page in EmbyPulse's existing permission model."""
import json

from fastapi import HTTPException, Request


def register_refine_permission():
    from app.routers import auth

    if "refine" not in auth.ALL_PERMISSIONS:
        auth.ALL_PERMISSIONS.append("refine")
    auth.PAGE_PERMISSION_MAP.update({
        "/refine": "refine",
        "/refine/items": "refine",
        "/refine/history": "refine",
        "/refine/config": "refine",
        "/refiner-ui/plans": "refine",
        "/refiner-ui/items": "refine",
        "/refiner-ui/history": "refine",
        "/refiner-ui/config": "refine",
    })


def require_refine_permission(request: Request):
    """Keep admin validation; allow only explicitly authorized, active local subaccounts."""
    from app.core import deps
    from app.routers import auth

    user = deps.get_current_user(request)
    if user is None:
        raise HTTPException(status_code=401, detail="未登录")
    if user.role == "admin":
        return deps.require_admin(request)
    if user.role != "sub_admin" or user.auth_type != "local":
        raise HTTPException(status_code=403, detail="无洗版管理页面权限")

    # Read persisted authorization on every request: stale sessions must not retain
    # revoked access, and changing a form option must never grant access by itself.
    try:
        row = auth.query_db(
            "SELECT is_enabled, role, permissions FROM local_users WHERE id = ?",
            (user.user_id,), one=True,
        )
        if not row or not row["is_enabled"] or row["role"] != "sub_admin":
            raise HTTPException(status_code=403, detail="账号不可用或角色已变更，请重新登录")
        permissions = row["permissions"]
        if isinstance(permissions, str):
            permissions = json.loads(permissions)
        if not isinstance(permissions, list) or not all(isinstance(p, str) for p in permissions):
            raise HTTPException(status_code=403, detail="无洗版管理页面权限")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=403, detail="无法确认洗版管理页面权限") from None

    if "refine" not in permissions and "all" not in permissions:
        raise HTTPException(status_code=403, detail="无洗版管理页面权限")
    user.permissions = list(permissions)
    # The existing layout/navigation reads this copy; refresh it only after the
    # authoritative database check succeeds. Persistent permissions are never changed.
    request.session["user"] = {**request.session.get("user", {}), "permissions": list(permissions)}
    return user
