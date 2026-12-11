from __future__ import annotations

import inspect
import re
from dataclasses import dataclass, field
from functools import wraps
from pathlib import Path
from typing import Any, Callable

from starlette.responses import Response


ADMIN_ASSET_PATH = "/api/manage/115-binding/ui.js"
USER_ASSET_PATH = "/api/user/115-binding/ui.js"
ADMIN_SCRIPT_TAG = f'<script src="{ADMIN_ASSET_PATH}" defer></script>'
USER_SCRIPT_TAG = f'<script src="{USER_ASSET_PATH}"></script>'

PROFILE_TOGGLE_BUTTON_HTML = (
    # Mirror neighboring profile actions: Alpine @click is the primary path on
    # this page. Keep a plain onclick fallback for non-Alpine contexts.
    '<button type="button" id="ep115-profile-toggle" '
    'class="py-2.5 rounded-xl bg-purple-50 text-purple-600 hover:bg-purple-100 '
    'dark:bg-purple-500/10 dark:text-purple-400 dark:hover:bg-purple-500/20 '
    'text-xs font-bold transition flex flex-col items-center justify-center '
    'border border-purple-200 dark:border-purple-500/20 relative z-20" '
    'aria-controls="ep115-profile-binding" aria-haspopup="dialog" '
    'aria-expanded="false" aria-label="绑定115" data-ep115-open="1" '
    '@click="window.__ep115Open115Binding && window.__ep115Open115Binding($event)" '
    'onclick="window.__ep115Open115Binding && window.__ep115Open115Binding(event); return false;">'
    '<i class="fa-solid fa-link text-lg mb-1" aria-hidden="true"></i>'
    '绑定115'
    '</button>'
)
PROFILE_LIBRARY_ENTERTAINMENT_GRID_RE = re.compile(
    r'(<!--\s*🔥\s*媒体库设置\s*\+\s*娱乐功能入口\s*-->\s*'
    r'<div class="w-full mt-2 grid )grid-cols-2( gap-2 z-10">\s*'
    r'(?:(?!</div>).)*?</div>)',
    re.DOTALL,
)

# Compatibility aliases for the earlier single-asset draft. New code should
# use the surface-specific constants above.
ASSET_PATH = USER_ASSET_PATH
SCRIPT_TAG = USER_SCRIPT_TAG

_BODY_END_RE = re.compile(r"</body\s*>", re.IGNORECASE)
_INSTALLATIONS: dict[int, "_Installation"] = {}
_PAGE_ASSETS = {
    "/users": (ADMIN_ASSET_PATH, ADMIN_SCRIPT_TAG),
    "/users_manage": (ADMIN_ASSET_PATH, ADMIN_SCRIPT_TAG),
    "/request": (USER_ASSET_PATH, USER_SCRIPT_TAG),
}


@dataclass
class _RouteRecord:
    route: Any
    original_endpoint: Any
    wrapped_endpoint: Any
    dependant: Any = None
    original_dependant_call: Any = None


@dataclass
class _ModuleRecord:
    module: Any
    name: str
    original_value: Any
    wrapped_value: Any


@dataclass
class _Installation:
    app: Any
    views: Any
    routes: list[_RouteRecord] = field(default_factory=list)
    modules: list[_ModuleRecord] = field(default_factory=list)


def _is_html_response(response: Any) -> bool:
    if getattr(response, "status_code", None) != 200:
        return False
    headers = getattr(response, "headers", None)
    content_type = ""
    if headers is not None:
        try:
            content_type = str(headers.get("content-type", ""))
        except Exception:
            content_type = ""
    if not content_type:
        content_type = str(getattr(response, "media_type", "") or "")
    content_type = content_type.lower()
    return "text/html" in content_type or "application/xhtml+xml" in content_type


def _iter_button_spans(html: str) -> list[re.Match[str]]:
    """Return non-overlapping button element matches in document order."""

    return list(
        re.finditer(
            r"<button\b[^>]*>[\s\S]*?</button>",
            html,
            flags=re.IGNORECASE,
        )
    )


def _button_label(match: re.Match[str]) -> str:
    inner = re.sub(r"<[^>]+>", " ", match.group(0))
    return re.sub(r"\s+", "", inner)


def _place_profile_toggle_in_middle(block: str) -> str:
    """Return a library/entertainment grid with 绑定115 between the two actions."""

    block = re.sub(
        r"\s*<button\b[^>]*\bid=[\"']ep115-profile-toggle[\"'][\s\S]*?</button>",
        "",
        block,
        flags=re.IGNORECASE,
    )
    block = block.replace("grid-cols-2", "grid-cols-3", 1)

    library_match = None
    entertainment_match = None
    for match in _iter_button_spans(block):
        label = _button_label(match)
        if library_match is None and label.endswith("媒体库设置"):
            library_match = match
            continue
        if entertainment_match is None and label.endswith("娱乐功能"):
            entertainment_match = match

    if library_match is not None:
        insert_at = library_match.end()
        return f"{block[:insert_at]}{PROFILE_TOGGLE_BUTTON_HTML}{block[insert_at:]}"
    if entertainment_match is not None:
        insert_at = entertainment_match.start()
        return f"{block[:insert_at]}{PROFILE_TOGGLE_BUTTON_HTML}{block[insert_at:]}"
    close_at = block.rfind("</div>")
    if close_at < 0:
        return f"{block}{PROFILE_TOGGLE_BUTTON_HTML}"
    return f"{block[:close_at]}{PROFILE_TOGGLE_BUTTON_HTML}{block[close_at:]}"


def _inject_profile_toggle_button(html: str) -> str:
    """Guarantee a visible 115 bind entry in the profile action grid.

    Frontend-only mounting is flaky across devices/logins because the vendor
    profile panel is Alpine-driven and may settle after script retries end.
    Write the button into the known library/entertainment grid whenever the
    page HTML is served, always between 媒体库设置 and 娱乐功能.
    """

    def repl(match: re.Match[str]) -> str:
        return _place_profile_toggle_in_middle(match.group(0))

    updated, count = PROFILE_LIBRARY_ENTERTAINMENT_GRID_RE.subn(repl, html, count=1)
    if count:
        return updated

    # Fallback when the vendor comment/grid wrapper drifts: operate near the
    # first 媒体库设置 action button if both profile actions still exist.
    buttons = _iter_button_spans(html)
    library_match = None
    entertainment_match = None
    for match in buttons:
        label = _button_label(match)
        if library_match is None and label.endswith("媒体库设置"):
            library_match = match
            continue
        if (
            library_match is not None
            and entertainment_match is None
            and label.endswith("娱乐功能")
        ):
            entertainment_match = match
            break
    if library_match is None or entertainment_match is None:
        return html

    html = re.sub(
        r"\s*<button\b[^>]*\bid=[\"']ep115-profile-toggle[\"'][\s\S]*?</button>",
        "",
        html,
        count=1,
        flags=re.IGNORECASE,
    )
    html = re.sub(
        r'(class="w-full mt-2 grid )grid-cols-2( gap-2 z-10")',
        r"\1grid-cols-3\2",
        html,
        count=1,
    )
    # Re-locate after cleanup/widen.
    buttons = _iter_button_spans(html)
    library_match = None
    for match in buttons:
        if _button_label(match).endswith("媒体库设置"):
            library_match = match
            break
    if library_match is None:
        return html
    insert_at = library_match.end()
    return f"{html[:insert_at]}{PROFILE_TOGGLE_BUTTON_HTML}{html[insert_at:]}"


def inject_script(
    response: Any,
    *,
    asset_path: str = USER_ASSET_PATH,
    script_tag: str = USER_SCRIPT_TAG,
) -> Any:
    """Inject one surface-specific external script into a vendor HTML response."""

    if not _is_html_response(response):
        return response
    body = getattr(response, "body", None)
    if not isinstance(body, bytes):
        return response
    try:
        text = body.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        return response

    changed = False
    if asset_path == USER_ASSET_PATH:
        patched = _inject_profile_toggle_button(text)
        if patched != text:
            text = patched
            changed = True

    if asset_path not in text:
        matches = list(_BODY_END_RE.finditer(text))
        if matches:
            insertion = matches[-1].start()
            text = f"{text[:insertion]}{script_tag}{text[insertion:]}"
            changed = True
        elif not changed:
            return response
    if not changed:
        return response
    encoded = text.encode("utf-8")
    try:
        response.body = encoded
        response.headers["content-length"] = str(len(encoded))
        response.headers["cache-control"] = "no-store"
    except Exception:
        return response
    return response


def _route_path(route: Any) -> str:
    return str(getattr(route, "path", "") or "").rstrip("/") or "/"


def _view_names(path: str) -> tuple[str, ...]:
    if path == "/request":
        return ("request_page", "request", "request_view")
    if path == "/users":
        return ("users_page", "users", "users_view")
    return ()


def _wrap_endpoint(
    endpoint: Callable[..., Any],
    *,
    asset_path: str,
    script_tag: str,
) -> Callable[..., Any]:
    if inspect.iscoroutinefunction(endpoint):

        @wraps(endpoint)
        async def async_wrapped(*args: Any, **kwargs: Any) -> Any:
            return inject_script(
                await endpoint(*args, **kwargs),
                asset_path=asset_path,
                script_tag=script_tag,
            )

        wrapped: Callable[..., Any] = async_wrapped
    else:

        @wraps(endpoint)
        def sync_wrapped(*args: Any, **kwargs: Any) -> Any:
            return inject_script(
                endpoint(*args, **kwargs),
                asset_path=asset_path,
                script_tag=script_tag,
            )

        wrapped = sync_wrapped
    setattr(wrapped, "__ep115_ui_wrapped__", True)
    setattr(wrapped, "__ep115_ui_asset_path__", asset_path)
    return wrapped


def _set_route_endpoint(route: Any, wrapped: Any) -> None:
    route.endpoint = wrapped
    dependant = getattr(route, "dependant", None)
    if dependant is not None:
        dependant.call = wrapped


def install_ui_integration(app: Any, views: Any = None) -> dict[str, Any]:
    """Install reversible wrappers around the vendor user-management pages."""

    key = id(app)
    existing = _INSTALLATIONS.get(key)
    if existing is not None and existing.app is app:
        return {
            "installed": True,
            "routes": len(existing.routes),
            "paths": sorted(_route_path(record.route) for record in existing.routes),
        }

    installation = _Installation(app=app, views=views)
    for route in getattr(app, "routes", ()):
        path = _route_path(route)
        asset = _PAGE_ASSETS.get(path)
        if asset is None:
            continue
        current = getattr(route, "endpoint", None)
        if not callable(current):
            continue
        if getattr(current, "__ep115_ui_wrapped__", False):
            continue
        asset_path, script_tag = asset
        wrapped = _wrap_endpoint(
            current,
            asset_path=asset_path,
            script_tag=script_tag,
        )
        dependant = getattr(route, "dependant", None)
        record = _RouteRecord(
            route=route,
            original_endpoint=current,
            wrapped_endpoint=wrapped,
            dependant=dependant,
            original_dependant_call=(
                getattr(dependant, "call", None) if dependant is not None else None
            ),
        )
        _set_route_endpoint(route, wrapped)
        installation.routes.append(record)

        if views is not None:
            for name in _view_names(path):
                if getattr(views, name, None) is current:
                    setattr(views, name, wrapped)
                    installation.modules.append(
                        _ModuleRecord(views, name, current, wrapped)
                    )
                    break

    _INSTALLATIONS[key] = installation
    return {
        "installed": True,
        "routes": len(installation.routes),
        "paths": sorted(_route_path(record.route) for record in installation.routes),
    }


def uninstall_ui_integration(app: Any, views: Any = None) -> bool:
    """Restore endpoints and module references changed by the installer."""

    del views
    installation = _INSTALLATIONS.get(id(app))
    if installation is None or installation.app is not app:
        return False
    for record in installation.routes:
        if getattr(record.route, "endpoint", None) is record.wrapped_endpoint:
            record.route.endpoint = record.original_endpoint
        dependant = getattr(record.route, "dependant", None)
        if (
            dependant is record.dependant
            and dependant is not None
            and getattr(dependant, "call", None) is record.wrapped_endpoint
        ):
            dependant.call = record.original_dependant_call
    for record in installation.modules:
        if getattr(record.module, record.name, None) is record.wrapped_value:
            setattr(record.module, record.name, record.original_value)
    _INSTALLATIONS.pop(id(app), None)
    return True


def _asset_response() -> Response:
    asset = (
        Path(__file__).resolve().parent
        / "static"
        / "ep115-existing-users.js"
    )
    return Response(
        content=asset.read_bytes(),
        status_code=200,
        headers={
            "Cache-Control": "no-store",
            "Content-Type": "application/javascript; charset=utf-8",
            "Content-Security-Policy": (
                "default-src 'none'; script-src 'self'; connect-src 'self'; "
                "img-src 'self' data:; style-src 'self' 'unsafe-inline'; "
                "base-uri 'none'; form-action 'self'"
            ),
            "X-Content-Type-Options": "nosniff",
        },
    )


def admin_ui_asset_response() -> Response:
    return _asset_response()


def user_ui_asset_response() -> Response:
    return _asset_response()


def existing_users_asset_response() -> Response:
    """Compatibility alias for the earlier single user-facing asset."""

    return user_ui_asset_response()


serve_existing_users_asset = existing_users_asset_response
existing_users_js_response = existing_users_asset_response


def _register_asset_route(app: Any, path: str, endpoint: Any) -> Any:
    for route in getattr(app, "routes", ()):
        if _route_path(route) == path:
            return route
    return app.add_api_route(
        path,
        endpoint,
        methods=["GET"],
        include_in_schema=False,
    )


def register_ui_asset_routes(app: Any) -> dict[str, Any]:
    return {
        "admin": _register_asset_route(
            app, ADMIN_ASSET_PATH, admin_ui_asset_response
        ),
        "user": _register_asset_route(
            app, USER_ASSET_PATH, user_ui_asset_response
        ),
    }


def register_existing_users_asset_route(app: Any) -> Any:
    """Compatibility wrapper; register both assets and return the user route."""

    return register_ui_asset_routes(app)["user"]


__all__ = [
    "ADMIN_ASSET_PATH",
    "ADMIN_SCRIPT_TAG",
    "ASSET_PATH",
    "SCRIPT_TAG",
    "USER_ASSET_PATH",
    "USER_SCRIPT_TAG",
    "admin_ui_asset_response",
    "existing_users_asset_response",
    "existing_users_js_response",
    "inject_script",
    "install_ui_integration",
    "register_existing_users_asset_route",
    "register_ui_asset_routes",
    "serve_existing_users_asset",
    "uninstall_ui_integration",
    "user_ui_asset_response",
]
