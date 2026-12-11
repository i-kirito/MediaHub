from __future__ import annotations

import logging
from collections import defaultdict
from typing import Any


logger = logging.getLogger(__name__)

_DASHBOARD_LAYOUT_PATH = "/api/dashboard/layout"
_TOP_MOVIES_PATH = "/api/stats/top_movies"


def _route_methods(route: Any) -> set[str]:
    return {
        str(method).upper()
        for method in (getattr(route, "methods", None) or ())
    }


def _endpoint_identity(route: Any) -> tuple[str, str]:
    endpoint = getattr(route, "endpoint", None)
    return (
        str(getattr(endpoint, "__module__", "")),
        str(getattr(endpoint, "__name__", endpoint.__class__.__name__)),
    )


def _endpoint_label(route: Any) -> str:
    module, name = _endpoint_identity(route)
    return f"{module}.{name}" if module else name


def _removal_reason(route: Any) -> str | None:
    path = str(getattr(route, "path", ""))
    methods = _route_methods(route)
    module, name = _endpoint_identity(route)

    # Match the known vendor routes narrowly.  Any future route that adds
    # another method is deliberately left for the duplicate audit below.
    if (
        path == _DASHBOARD_LAYOUT_PATH
        and module == "app.routers.system"
        and methods in ({"GET"}, {"POST"})
    ):
        return "legacy_system_dashboard_layout"

    if (
        path == _TOP_MOVIES_PATH
        and module == "app.routers.stats"
        and name == "_get_top_movies"
        and methods == {"GET"}
    ):
        return "unauthenticated_top_movies"

    return None


def _duplicate_routes(routes: list[Any]) -> list[dict[str, Any]]:
    by_method_path: dict[tuple[str, str], list[Any]] = defaultdict(list)
    for route in routes:
        path = getattr(route, "path", None)
        if not isinstance(path, str):
            continue
        for method in _route_methods(route):
            by_method_path[(method, path)].append(route)

    duplicates: list[dict[str, Any]] = []
    for (method, path), matching_routes in sorted(by_method_path.items()):
        if len(matching_routes) < 2:
            continue
        duplicates.append(
            {
                "method": method,
                "path": path,
                "endpoints": [
                    _endpoint_label(route) for route in matching_routes
                ],
            }
        )
    return duplicates


def install_route_hygiene(app: Any) -> dict[str, Any]:
    """Remove only known shadow routes and report every duplicate left behind.

    FastAPI dispatches the first matching route, while its OpenAPI schema can
    describe a later route with the same method/path.  The vendor image
    currently contains three known shadow routes that create exactly that
    mismatch.  This installer intentionally does not guess about other
    duplicates: unknown pairs remain registered and are included in the report.
    """

    routes = list(app.router.routes)
    kept_routes: list[Any] = []
    removed: list[dict[str, Any]] = []

    for route in routes:
        reason = _removal_reason(route)
        if reason is None:
            kept_routes.append(route)
            continue
        removed.append(
            {
                "path": str(getattr(route, "path", "")),
                "methods": sorted(_route_methods(route)),
                "endpoint": _endpoint_label(route),
                "reason": reason,
            }
        )

    if len(kept_routes) != len(routes):
        app.router.routes[:] = kept_routes

    remaining_duplicates = _duplicate_routes(list(app.router.routes))
    report = {
        "removed": removed,
        "remaining_duplicates": remaining_duplicates,
    }
    app.state.route_hygiene_report = report
    app.openapi_schema = None

    logger.info(
        "[ROUTE-HYGIENE] removed=%s remaining_duplicates=%s",
        removed,
        remaining_duplicates,
    )
    if remaining_duplicates:
        logger.warning(
            "[ROUTE-HYGIENE] unresolved_duplicate_routes=%s",
            remaining_duplicates,
        )
    return report


def finalize_route_hygiene(app: Any) -> dict[str, Any]:
    """Audit the final route table without changing any registered route."""

    remaining_duplicates = _duplicate_routes(list(app.router.routes))
    previous_report = getattr(app.state, "route_hygiene_report", None)
    if isinstance(previous_report, dict):
        removed = previous_report.get("removed", [])
    else:
        removed = []
    report = {
        "removed": removed,
        "remaining_duplicates": remaining_duplicates,
    }
    app.state.route_hygiene_report = report

    logger.info(
        "[ROUTE-HYGIENE] final_audit removed=%s remaining_duplicates=%s",
        removed,
        remaining_duplicates,
    )
    if remaining_duplicates:
        logger.warning(
            "[ROUTE-HYGIENE] final_audit unresolved_duplicate_routes=%s",
            remaining_duplicates,
        )
    return report
