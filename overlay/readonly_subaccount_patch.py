"""Allow read-only dashboard information for authenticated subaccounts.

Only routes that return non-sensitive, read-only data are promoted from
``require_admin`` to ``require_login``. Administrative refresh and status
routes remain protected by the original dependency.
"""

from __future__ import annotations

from app.core.deps import require_admin, require_login

_READONLY_ROUTES = frozenset({
    "/api/system/weather",
    "/api/dashboard/attention",
})


def install_readonly_subaccount_patch(app) -> bool:
    patched = []
    for route in list(getattr(app, "routes", []) or []):
        if getattr(route, "path", None) not in _READONLY_ROUTES:
            continue
        dependant = getattr(route, "dependant", None)
        if dependant is None:
            continue
        changed = 0
        for dependency in list(getattr(dependant, "dependencies", []) or []):
            if getattr(dependency, "call", None) is require_admin:
                dependency.call = require_login
                changed += 1
        if changed:
            patched.append(route.path)
    print(f"[EP-READONLY-AUTH] installed routes={patched}", flush=True)
    return len(patched) == len(_READONLY_ROUTES)
