"""Keep the official authenticated avatar proxy, replace its retired fallback."""

from functools import wraps
import inspect
from pathlib import Path

from starlette.responses import Response


ROUTE_PATH = "/api/proxy/user_image/{user_id}"
RETIRED_FALLBACK = "https://img.hotimg.com/a444d32a033994d5b.png"
DEFAULT_AVATAR = Path("/workspace/static/img/avatar-default.svg")


def replace_retired_fallback(response, avatar):
    if (
        response.status_code in (301, 302, 303, 307, 308)
        and response.headers.get("location") == RETIRED_FALLBACK
    ):
        return Response(
            avatar,
            media_type="image/svg+xml",
            headers={
                "Cache-Control": "private, no-store",
                "CDN-Cache-Control": "no-store",
                "Vary": "Cookie",
                "X-Content-Type-Options": "nosniff",
            },
        )
    return response


def install_avatar_fallback_patch(app):
    """Wrap only the avatar response; retain auth, dependencies and real images."""
    avatar = DEFAULT_AVATAR.read_bytes()
    for route in app.routes:
        if getattr(route, "path", None) != ROUTE_PATH:
            continue
        original = route.dependant.call
        if getattr(original, "_local_avatar_fallback", False):
            return True
        if inspect.iscoroutinefunction(original):
            @wraps(original)
            async def patched(*args, **kwargs):
                return replace_retired_fallback(await original(*args, **kwargs), avatar)
        else:
            @wraps(original)
            def patched(*args, **kwargs):
                return replace_retired_fallback(original(*args, **kwargs), avatar)
        patched._local_avatar_fallback = True
        route.endpoint = patched
        route.dependant.call = patched
        return True
    raise RuntimeError("User avatar route is missing; avatar fallback not installed")
