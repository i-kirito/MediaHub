"""Make the request-auto ``space`` profile honor large-release preference.

The vendor profile named ``space`` favors 1080P and H.265.  That is a good
storage-saving policy, but it contradicts the dashboard wording when an
operator selects a large-release policy.  This bridge leaves all vendor
eligibility checks intact, then ranks the surviving HDHive resources as:

``Remux > original disc > other``; within the same format class, larger
resources win.  It never enqueues, unlocks, transfers, pauses, or deletes a
resource by itself; it only changes the candidate chosen by the existing
request-auto worker.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from typing import Any


logger = logging.getLogger(__name__)
_PATCH_MARKER = "__ep_large_release_priority__"
_PROFILE = "space"

_REMUX_MARKERS = (
    "remux",
    "bdremux",
    "blu-ray remux",
    "bluray remux",
)
_DISC_MARKERS = (
    "原盘",
    "bdmv",
    "full disc",
    "full-disc",
    "full bluray",
    "full-bluray",
    "bd25",
    "bd50",
    "bd66",
    "bd100",
)
_UHD_MARKERS = ("2160p", "2160", "4k", "uhd")
_BLURAY_MARKERS = ("bluray", "blu-ray", "bdrip")


def _text(value: Any) -> str:
    return str(value or "").casefold()


def _has_marker(text: str, markers: Sequence[str]) -> bool:
    return any(marker in text for marker in markers)


def _format_class(text: str) -> tuple[int, str]:
    """Return the explicit user-selected release-format ordering."""

    if _has_marker(text, _REMUX_MARKERS):
        return 3, "Remux"
    if _has_marker(text, _DISC_MARKERS):
        return 2, "原盘"
    return 1, "普通版本"


def _safe_size_gb(service: Any, resource: Mapping[str, Any]) -> float | None:
    value = resource.get("share_size") or resource.get("size")
    try:
        parsed = service._parse_size_gb(value)
    except Exception:
        return None
    try:
        size = float(parsed)
    except (TypeError, ValueError):
        return None
    return size if size > 0 else None


def _safe_points(service: Any, resource: Mapping[str, Any]) -> float:
    try:
        return float(service._sortable_points(resource.get("unlock_points")))
    except Exception:
        return 999999.0


def _summary(
    service: Any,
    resource: Mapping[str, Any],
    score: int | None,
    reasons: Sequence[str],
    features: Sequence[str],
    *,
    size_gb: float | None,
    format_label: str | None = None,
    rank: int | None = None,
    vendor_score: int | None = None,
) -> dict[str, Any]:
    final_reasons = [str(value)[:160] for value in reasons]
    final_features = [str(value)[:80] for value in features]
    if format_label and rank is not None:
        final_reasons.append(
            f"大体积排序 #{rank} · {format_label}"
            + (f" · {size_gb:.1f}GB" if size_gb is not None else " · 体积未知")
        )
    if format_label and format_label not in final_features:
        final_features.append(format_label)
    if "大体积优先" not in final_features:
        final_features.append("大体积优先")
    return {
        "title": str(service._resource_title(dict(resource)) or "未知资源")[:180],
        "slug": str(resource.get("slug") or "")[:120],
        "score": score,
        "vendor_score": vendor_score,
        "reasons": final_reasons,
        "features": final_features,
        "points": resource.get("unlock_points"),
        "size": str(resource.get("share_size") or resource.get("size") or "")[:80],
        "size_gb": round(size_gb, 3) if size_gb is not None else None,
        "format_priority": format_label,
        "volume_rank": rank,
    }


def _volume_sort_key(item: Mapping[str, Any]) -> tuple[float, ...]:
    """Ordering is intentionally format first, as requested by the user."""

    return (
        float(item["format_rank"]),
        1.0 if item["size_gb"] is not None else 0.0,
        float(item["size_gb"] or 0.0),
        1.0 if item["is_uhd"] else 0.0,
        1.0 if item["is_bluray"] else 0.0,
        float(item["vendor_score"] or 0),
        -float(item["points"]),
        -float(item["index"]),
    )


def select_large_release_resource(
    service: Any,
    resources: Sequence[Mapping[str, Any]],
    job: Mapping[str, Any],
    settings: Mapping[str, Any],
    plugin: Any,
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Apply the large-release ordering after vendor safety filtering."""

    eligible: list[dict[str, Any]] = []
    filtered: list[dict[str, Any]] = []
    for index, raw_resource in enumerate(resources or []):
        if not isinstance(raw_resource, Mapping):
            continue
        resource = dict(raw_resource)
        vendor_score, reasons, features = service._score_resource(
            resource, dict(job), dict(settings), plugin
        )
        resource_text = _text(service._resource_text(resource))
        size_gb = _safe_size_gb(service, resource)
        if vendor_score is None:
            filtered.append(
                _summary(
                    service,
                    resource,
                    None,
                    reasons,
                    features,
                    size_gb=size_gb,
                )
            )
            continue
        format_rank, format_label = _format_class(resource_text)
        eligible.append(
            {
                "resource": resource,
                "vendor_score": int(vendor_score),
                "reasons": list(reasons),
                "features": list(features),
                "size_gb": size_gb,
                "format_rank": format_rank,
                "format_label": format_label,
                "is_uhd": _has_marker(resource_text, _UHD_MARKERS),
                "is_bluray": _has_marker(resource_text, _BLURAY_MARKERS),
                "points": _safe_points(service, resource),
                "index": index,
            }
        )

    eligible.sort(key=_volume_sort_key, reverse=True)
    candidates: list[dict[str, Any]] = []
    for rank, item in enumerate(eligible, start=1):
        # Preserve the existing 0-100 contract. The first ranked item is
        # always eligible at any valid minimum score; lower ranks remain
        # visible in diagnostics and obey a deliberately diminishing score.
        score = max(30, 101 - rank)
        candidates.append(
            _summary(
                service,
                item["resource"],
                score,
                item["reasons"],
                item["features"],
                size_gb=item["size_gb"],
                format_label=item["format_label"],
                rank=rank,
                vendor_score=item["vendor_score"],
            )
        )

    minimum_score = int(settings.get("minimum_score") or 60)
    selected_item = eligible[0] if eligible and candidates[0]["score"] >= minimum_score else None
    diagnostics = {
        "candidate_count": len(eligible),
        "filtered_count": len(filtered),
        "minimum_score": minimum_score,
        "selection_policy": "remux>disc>size>uhd>bluray>quality>points",
        "candidates": candidates[:10],
        "filtered": filtered[:20],
    }
    return (dict(selected_item["resource"]) if selected_item else None), diagnostics


def install_request_auto_volume_priority_patch(app: Any | None = None) -> bool:
    """Install the ``space`` profile selection correction exactly once."""

    try:
        from app.services import request_auto_service as module
    except Exception:
        logger.exception("[自动接单] 大体积选源补丁加载失败")
        return False

    service_class = getattr(module, "RequestAutoService", None)
    current = getattr(service_class, "_select_hdhive_resource", None)
    if not callable(current):
        return False
    if getattr(current, _PATCH_MARKER, False):
        if app is not None:
            app.state.ep_request_auto_volume_priority = "installed"
        return True

    def select_hdhive_resource(
        self: Any,
        resources: Sequence[Mapping[str, Any]],
        job: Mapping[str, Any],
        settings: Mapping[str, Any],
        plugin: Any,
    ) -> tuple[dict[str, Any] | None, dict[str, Any]]:
        if str(settings.get("quality_profile") or "") == _PROFILE:
            return select_large_release_resource(self, resources, job, settings, plugin)
        return current(self, resources, job, settings, plugin)

    setattr(select_hdhive_resource, _PATCH_MARKER, True)
    select_hdhive_resource.__wrapped__ = current
    service_class._select_hdhive_resource = select_hdhive_resource
    if app is not None:
        app.state.ep_request_auto_volume_priority = "installed"
    return True


__all__ = [
    "install_request_auto_volume_priority_patch",
    "select_large_release_resource",
]
