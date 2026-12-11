"""Fix user media-library hide/show so hidden libraries can be restored.

Vendor bug:
1. Hiding a library writes Emby Policy.EnabledFolders without the library.
2. GET /api/user/libraries later treats the reduced EnabledFolders as the
   admin baseline (admin_enabled_folders) and permanently drops those libs
   from the UI, so users cannot unhide them.

Fix strategy:
- Keep admin_enabled_folders as the stable admin-allowed baseline.
- Never shrink admin_enabled_folders when the user only toggles hide/show.
- Compute EnabledFolders = admin_allowed - user_hidden on every save.
- Heal already-corrupted admin_enabled_folders by unioning current Emby
  EnabledFolders with stored hidden_libraries / admin baseline.
- VIP and administrator accounts may choose from every current library.
- Other accounts remain bounded by the administrator-granted library set,
  while still being able to hide and restore those granted libraries.
- Keep the user-center selector and the admin user-management library editor
  synchronized through the same Emby policy and metadata.
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import Request
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

EMPTY_BASELINE_SENTINEL = "__ep_none__"


class HiddenLibrariesBody(BaseModel):
    hidden_libraries: list[str] = Field(default_factory=list)




def _as_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if value is None:
        return []
    return [value]


def _split_csv(value: Any) -> set[str]:
    if not value:
        return set()
    if isinstance(value, (list, tuple, set)):
        return {str(x).strip() for x in value if str(x).strip()}
    return {part.strip() for part in str(value).split(",") if part.strip()}


def _join_csv(values: set[str] | list[str]) -> str:
    return ",".join(sorted({str(v).strip() for v in values if str(v).strip()}))


def _session_user_id(request: Request) -> str | None:
    session = getattr(request, "session", None) or {}
    user = session.get("req_user") if hasattr(session, "get") else None
    if not isinstance(user, dict):
        return None
    user_id = user.get("Id") or user.get("id")
    return str(user_id) if user_id else None


def _library_guids(libs: list[dict[str, Any]]) -> list[str]:
    out: list[str] = []
    for lib in libs:
        if not isinstance(lib, dict):
            continue
        guid = lib.get("Guid") or lib.get("guid") or lib.get("ItemId") or lib.get("Id")
        if guid:
            out.append(str(guid))
    return out


def _ensure_users_meta_row(conn: Any, user_id: str) -> None:
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM users_meta WHERE user_id = ? LIMIT 1", (user_id,))
    row = cur.fetchone()
    if row:
        return
    # Best-effort insert; schema differs slightly across builds.
    try:
        cur.execute("INSERT INTO users_meta (user_id) VALUES (?)", (user_id,))
    except Exception:
        try:
            cur.execute(
                "INSERT INTO users_meta (user_id, hidden_libraries) VALUES (?, ?)",
                (user_id, ""),
            )
        except Exception:
            logger.debug("[EP115-LIB] users_meta_insert_skipped user=%s", user_id)


def _ensure_col(conn: Any, table: str, column: str, decl: str = "TEXT") -> None:
    from app.routers.users import _ensure_column
    try:
        _ensure_column(conn, table, column, decl)
    except TypeError:
        _ensure_column(conn, table, column)


def _load_meta(conn: Any, user_id: str) -> tuple[set[str] | None, set[str]]:
    _ensure_col(conn, "users_meta", "admin_enabled_folders")
    _ensure_col(conn, "users_meta", "hidden_libraries", "TEXT DEFAULT ''")
    _ensure_users_meta_row(conn, user_id)
    cur = conn.cursor()
    cur.execute(
        "SELECT admin_enabled_folders, hidden_libraries FROM users_meta WHERE user_id = ?",
        (user_id,),
    )
    row = cur.fetchone()
    if not row:
        return None, set()
    admin_raw = row[0] if len(row) > 0 else None
    hidden_raw = row[1] if len(row) > 1 else None
    if admin_raw == EMPTY_BASELINE_SENTINEL:
        admin = set()
    else:
        admin = _split_csv(admin_raw) if admin_raw not in (None, "") else None
    hidden = _split_csv(hidden_raw)
    return admin, hidden


def _is_vip_user(conn: Any, user_id: str) -> bool:
    try:
        cur = conn.cursor()
        cur.execute("SELECT is_vip FROM users_meta WHERE user_id = ? LIMIT 1", (user_id,))
        row = cur.fetchone()
        return bool(row and int(row[0] or 0) == 1)
    except Exception:
        return False


def _save_meta(
    conn: Any,
    user_id: str,
    *,
    admin_enabled: set[str] | None = None,
    reset_admin: bool = False,
    hidden: set[str] | None = None,
) -> None:
    _ensure_col(conn, "users_meta", "admin_enabled_folders")
    _ensure_col(conn, "users_meta", "hidden_libraries", "TEXT DEFAULT ''")
    _ensure_users_meta_row(conn, user_id)
    cur = conn.cursor()
    if reset_admin:
        cur.execute(
            "UPDATE users_meta SET admin_enabled_folders = ? WHERE user_id = ?",
            ("", user_id),
        )
    elif admin_enabled is not None:
        if admin_enabled:
            cur.execute(
                "UPDATE users_meta SET admin_enabled_folders = ? WHERE user_id = ?",
                (_join_csv(admin_enabled), user_id),
            )
        else:
            # Empty set means "no libraries allowed". Keep it distinct from an
            # unrestricted empty string, which is interpreted as None.
            cur.execute(
                "UPDATE users_meta SET admin_enabled_folders = ? WHERE user_id = ?",
                (EMPTY_BASELINE_SENTINEL, user_id),
            )
    if hidden is not None:
        cur.execute(
            "UPDATE users_meta SET hidden_libraries = ? WHERE user_id = ?",
            (_join_csv(hidden), user_id),
        )
    conn.commit()


def _library_choice_meta(
    *,
    enable_all: bool,
    enabled_folders: list[str] | set[str] | tuple[str, ...],
    all_guids: set[str],
) -> tuple[set[str] | None, set[str]]:
    """Translate the admin library editor choice into baseline and hidden sets."""
    if enable_all:
        return None, set()
    allowed = {str(value) for value in enabled_folders if str(value)} & all_guids
    return allowed, set(all_guids) - allowed


def sync_admin_library_choice(
    conn: Any,
    user_id: str,
    *,
    enable_all: bool,
    enabled_folders: list[str] | set[str] | tuple[str, ...],
    all_guids: set[str],
) -> None:
    """Persist the admin editor choice so the user-center selector stays in sync."""
    if not all_guids:
        raise RuntimeError("媒体库列表为空，拒绝覆盖用户权限")
    allowed, hidden = _library_choice_meta(
        enable_all=enable_all,
        enabled_folders=enabled_folders,
        all_guids=all_guids,
    )
    if allowed is None:
        _save_meta(conn, user_id, reset_admin=True, hidden=hidden)
    else:
        _save_meta(conn, user_id, admin_enabled=allowed, hidden=hidden)


def invalidate_user_access_cache() -> None:
    try:
        from app.routers.users import invalidate_emby_users_cache

        invalidate_emby_users_cache()
    except Exception as exc:
        logger.debug("[EP115-LIB] cache_invalidate_skipped: %s", exc)


def _fetch_virtual_folders(media_api: Any) -> list[dict[str, Any]]:
    res = media_api.get("/Library/VirtualFolders", timeout=5)
    if getattr(res, "status_code", 500) != 200:
        raise RuntimeError("媒体服务器无法连接")
    payload = res.json()
    if isinstance(payload, list):
        return [x for x in payload if isinstance(x, dict)]
    if isinstance(payload, dict):
        items = payload.get("Items") or payload.get("items") or []
        if isinstance(items, list):
            return [x for x in items if isinstance(x, dict)]
    return []


def _fetch_user_policy(media_api: Any, user_id: str) -> dict[str, Any]:
    res = media_api.get(f"/Users/{user_id}", timeout=5)
    if getattr(res, "status_code", 500) != 200:
        raise RuntimeError("用户信息获取失败")
    data = res.json() if hasattr(res, "json") else {}
    if not isinstance(data, dict):
        return {}
    policy = data.get("Policy") or data.get("policy") or {}
    return dict(policy) if isinstance(policy, dict) else {}


def _resolve_admin_baseline(
    *,
    all_guids: set[str],
    policy: dict[str, Any],
    stored_admin: set[str] | None,
    stored_hidden: set[str],
    unrestricted: bool = False,
) -> set[str] | None:
    """Return admin-allowed library set.

    None means the account may choose from every current library. VIP and
    administrator accounts use that mode; other users keep their granted set.
    """
    if unrestricted or policy.get("EnableAllFolders") is True:
        return None
    if stored_admin == set():
        return set()

    enabled = {str(value) for value in _as_list(policy.get("EnabledFolders"))}
    current = (enabled | stored_hidden) & all_guids
    stored = set(stored_admin or set()) & all_guids
    baseline = (stored | current) & all_guids
    return baseline


def _available_guids(all_guids: set[str], admin_baseline: set[str] | None) -> set[str]:
    return set(all_guids) if admin_baseline is None else set(admin_baseline) & all_guids


def _can_self_manage_libraries(is_vip: bool, policy: dict[str, Any]) -> bool:
    """Every signed-in account may manage its own granted library visibility.

    The grant itself stays bounded by ``available_guids``; only VIP members and
    administrators get the unrestricted (all-library) privilege.
    """
    return True


def api_get_user_libraries_fixed(request: Request) -> dict[str, Any]:
    from app.core.database import SYSTEM_DB_PATH, get_db_connection
    from app.routers.users import media_api

    user_id = _session_user_id(request)
    if not user_id:
        return {"status": "error", "message": "请先登录"}

    try:
        libs = _fetch_virtual_folders(media_api)
        all_guids = set(_library_guids(libs))
        policy = _fetch_user_policy(media_api, user_id)

        conn = get_db_connection(SYSTEM_DB_PATH)
        try:
            stored_admin, stored_hidden = _load_meta(conn, user_id)
            is_vip = _is_vip_user(conn, user_id)
            is_admin = policy.get("IsAdministrator") is True
            can_modify = _can_self_manage_libraries(is_vip, policy)
            unrestricted = is_vip or is_admin
            admin_baseline = _resolve_admin_baseline(
                all_guids=all_guids,
                policy=policy,
                stored_admin=stored_admin,
                stored_hidden=stored_hidden,
                unrestricted=unrestricted,
            )
            available_guids = _available_guids(all_guids, admin_baseline)
            # Preserve an explicit admin grant when VIP/admin self-service is
            # active, so revoking VIP does not silently leave the account on
            # the full self-service baseline.
            if admin_baseline is not None and admin_baseline != stored_admin:
                _save_meta(conn, user_id, admin_enabled=admin_baseline)
            hidden = stored_hidden & available_guids
            # Keep hidden meta clean against current library list.
            if hidden != stored_hidden:
                _save_meta(conn, user_id, hidden=hidden)
        finally:
            try:
                conn.close()
            except Exception:
                pass

        result = []
        for lib in libs:
            guid = str(lib.get("Guid") or "").strip()
            if not guid:
                continue
            if guid not in available_guids:
                # Truly admin-blocked libraries stay invisible.
                continue
            result.append(
                {
                    "id": guid,
                    "name": lib.get("Name") or "未知",
                    "hidden": guid in hidden,
                }
            )
        return {
            "status": "success",
            "data": result,
            "vip_self_service": is_vip,
            "administrator_self_service": is_admin,
            "can_modify_libraries": can_modify,
        }
    except Exception as exc:
        logger.error("[EP115-LIB] get_failed: %s", exc)
        return {"status": "error", "message": "操作失败，请查看日志"}


def api_update_hidden_libraries_fixed(request: Request, data: HiddenLibrariesBody) -> dict[str, Any]:
    from app.core.database import SYSTEM_DB_PATH, get_db_connection
    from app.routers.users import media_api

    user_id = _session_user_id(request)
    if not user_id:
        return {"status": "error", "message": "请先登录"}

    try:
        requested_hidden = _split_csv(getattr(data, "hidden_libraries", None) or [])
        libs = _fetch_virtual_folders(media_api)
        all_guids = set(_library_guids(libs))
        policy = _fetch_user_policy(media_api, user_id)

        conn = get_db_connection(SYSTEM_DB_PATH)
        try:
            stored_admin, stored_hidden = _load_meta(conn, user_id)
            is_vip = _is_vip_user(conn, user_id)
            is_admin = policy.get("IsAdministrator") is True
            unrestricted = is_vip or is_admin
            admin_baseline = _resolve_admin_baseline(
                all_guids=all_guids,
                policy=policy,
                stored_admin=stored_admin,
                stored_hidden=stored_hidden,
                unrestricted=unrestricted,
            )
            available = _available_guids(all_guids, admin_baseline)

            out_of_scope = sorted(requested_hidden - available)
            if out_of_scope:
                names = {
                    str(lib.get("Guid") or "").strip(): lib.get("Name")
                    for lib in libs
                }
                labels = "、".join(
                    str(names.get(guid) or guid) for guid in out_of_scope
                )
                return {
                    "status": "error",
                    "message": f"无权修改未授权的媒体库：{labels}",
                    "vip_self_service": is_vip,
                    "administrator_self_service": is_admin,
                    "can_modify_libraries": True,
                }

            if admin_baseline is not None and admin_baseline != stored_admin:
                _save_meta(conn, user_id, admin_enabled=admin_baseline)

            hidden = set(requested_hidden)
            enabled = [g for g in available if g not in hidden]
            _save_meta(conn, user_id, hidden=hidden)
        finally:
            try:
                conn.close()
            except Exception:
                pass

        # Persist the user's display choice to Emby. Ordinary accounts always
        # keep an explicit folder list so saving never grants unrestricted
        # access; only VIP members and administrators may use EnableAllFolders.
        new_policy = dict(policy)
        if not unrestricted:
            new_policy["EnableAllFolders"] = False
            new_policy["EnabledFolders"] = sorted(enabled)
        elif hidden or set(enabled) != all_guids:
            new_policy["EnableAllFolders"] = False
            new_policy["EnabledFolders"] = sorted(enabled)
        else:
            new_policy["EnableAllFolders"] = True
            new_policy["EnabledFolders"] = []
        response = media_api.post(
            f"/Users/{user_id}/Policy",
            json=new_policy,
            timeout=5,
        )
        status_code = int(getattr(response, "status_code", 500) or 500)
        if not 200 <= status_code < 300:
            raise RuntimeError(f"Emby 拒绝保存媒体库权限 ({status_code})")
        invalidate_user_access_cache()
        return {
            "status": "success",
            "message": "设置已保存，并同步 Emby 媒体库显示设置",
            "vip_self_service": is_vip,
            "administrator_self_service": is_admin,
            "can_modify_libraries": True,
        }
    except Exception as exc:
        logger.error("[EP115-LIB] update_failed: %s", exc)
        return {"status": "error", "message": "操作失败，请查看日志"}


def _remove_routes(app: Any, path: str, methods: set[str]) -> int:
    routes = list(getattr(app.router, "routes", []) or [])
    kept = []
    removed = 0
    for route in routes:
        if isinstance(route, APIRoute) and route.path == path:
            route_methods = set(route.methods or set())
            if not methods or not route_methods.isdisjoint(methods):
                removed += 1
                continue
        kept.append(route)
    app.router.routes = kept
    return removed


def _install_route(app: Any, path: str, endpoint: Any, methods: list[str]) -> None:
    # Fresh FastAPI route registration rebuilds a valid request handler.
    app.add_api_route(path, endpoint, methods=methods)


def install_library_settings_patch(app: Any | None = None) -> bool:
    try:
        if app is None:
            from app.main import app as main_app

            app = main_app

        # Override module callables for any direct imports.
        try:
            from app.routers import users as users_mod

            users_mod.api_get_user_libraries = api_get_user_libraries_fixed
            users_mod.api_update_hidden_libraries = api_update_hidden_libraries_fixed
        except Exception as exc:
            logger.debug("[EP115-LIB] module_override_failed: %s", exc)

        # Replace broken/old routes with freshly registered handlers.
        r1 = _remove_routes(app, "/api/user/libraries", {"GET"})
        r2 = _remove_routes(app, "/api/user/hidden_libraries", {"POST"})
        _install_route(app, "/api/user/libraries", api_get_user_libraries_fixed, ["GET"])
        _install_route(
            app,
            "/api/user/hidden_libraries",
            api_update_hidden_libraries_fixed,
            ["POST"],
        )
        ok = True
        msg = (
            f"[EP115-LIB] patch_installed removed_get={r1} removed_update={r2} ok={ok}"
        )
        logger.info(msg)
        print(msg, flush=True)
        try:
            app.state.ep115_library_settings_patch = "installed"
        except Exception:
            pass

        # Re-assert after startup in case other hooks reorder routes.
        if not getattr(app.state, "_ep115_library_settings_startup_hook", False):
            @app.on_event("startup")
            async def _ep115_library_settings_startup() -> None:
                try:
                    # Avoid infinite recursion through the flag.
                    app.state._ep115_library_settings_reentry = True
                    install_library_settings_patch(app)
                except Exception as exc:  # pragma: no cover
                    logger.error("[EP115-LIB] startup_reinstall_failed: %s", exc)
                finally:
                    try:
                        app.state._ep115_library_settings_reentry = False
                    except Exception:
                        pass

            app.state._ep115_library_settings_startup_hook = True
        return ok
    except Exception as exc:
        logger.error("[EP115-LIB] patch_install_failed: %s", exc)
        print(f"[EP115-LIB] patch_install_failed: {exc}", flush=True)
        try:
            if app is not None:
                app.state.ep115_library_settings_patch = "failed"
        except Exception:
            pass
        return False
