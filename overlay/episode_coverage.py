"""Shared episode coverage semantics for request completion and AI diagnosis."""
from __future__ import annotations

from typing import Any, Iterable


def _positive_int(value: Any, *, minimum: int = 1) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    return number if minimum <= number <= 10000 else None


def episode_numbers(items: Iterable[dict[str, Any]], season: int, *, max_span: int = 1000) -> set[int]:
    """Return real episode numbers for one season, including multi-episode files."""
    covered: set[int] = set()
    for item in items:
        if (
            not isinstance(item, dict)
            or item.get("Type") not in (None, "Episode")
            or item.get("IsMissing")
            or item.get("IsVirtualItem")
            or item.get("LocationType") == "Virtual"
            or not item.get("Path")
        ):
            continue
        parent = _positive_int(item.get("ParentIndexNumber"), minimum=0)
        first = _positive_int(item.get("IndexNumber"))
        if parent != season or first is None:
            continue
        last = _positive_int(item.get("IndexNumberEnd") or first)
        if last is None or last < first or last - first > max_span:
            continue
        covered.update(range(first, last + 1))
    return covered


def coverage_snapshot(
    items: Iterable[dict[str, Any]],
    season: int,
    expected: Iterable[int] | None,
) -> dict[str, Any]:
    """Build a structured fact set without turning unknown data into zero."""
    present = episode_numbers(items, season)
    if expected is None:
        return {
            "season": season,
            "status": "unknown",
            "expected_count": None,
            "present_count": len(present),
            "missing_count": None,
            "expected_episodes": None,
            "present_episodes": sorted(present),
            "missing_episodes": None,
            "diagnostic": "expected_episodes_unknown",
        }

    expected_set = {int(number) for number in expected if _positive_int(number) is not None}
    missing = sorted(expected_set - present)
    if not expected_set:
        status = "unknown"
        diagnostic = "expected_episodes_empty"
    elif not missing:
        status = "confirmed_complete"
        diagnostic = ""
    elif not present:
        status = "confirmed_empty"
        diagnostic = ""
    else:
        status = "confirmed_partial"
        diagnostic = ""
    return {
        "season": season,
        "status": status,
        "expected_count": len(expected_set),
        "present_count": len(expected_set & present),
        "missing_count": len(missing),
        "expected_episodes": sorted(expected_set),
        "present_episodes": sorted(expected_set & present),
        "missing_episodes": missing,
        "diagnostic": diagnostic,
    }


def unknown_coverage(season: int, diagnostic: str, *, present: Iterable[int] | None = None) -> dict[str, Any]:
    present_set = sorted({int(number) for number in (present or [])})
    return {
        "season": season,
        "status": "unknown",
        "expected_count": None,
        "present_count": len(present_set),
        "missing_count": None,
        "expected_episodes": None,
        "present_episodes": present_set,
        "missing_episodes": None,
        "diagnostic": diagnostic,
    }
