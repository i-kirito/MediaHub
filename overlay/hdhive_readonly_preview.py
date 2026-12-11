from __future__ import annotations

from .hdhive_verified_transfer import (
    BLOCKED_MEDIA,
    TRANSFERABLE_MEDIA,
    UnlockConfirmationRequired,
)
from .season_preview import is_auxiliary_archive


async def preview_files(request_files, fallback, normalise):
    failure = "official_empty_unverified"
    try:
        response = await request_files()
    except Exception:
        failure = "preview_gateway_unavailable"
    else:
        if not isinstance(response, dict) or response.get("success") is False:
            failure = "preview_gateway_unavailable"
        else:
            data = response.get("data")
            if not isinstance(data, dict) or not isinstance(data.get("files"), list):
                failure = "preview_invalid_response"
            else:
                files = normalise(data["files"], limit=10000)
                if files:
                    try:
                        total = max(len(files), int(data.get("file_count") or len(files)))
                    except (TypeError, ValueError, OverflowError):
                        total = len(files)
                    truncated = total > len(files) or len(data["files"]) > len(files)
                    blocked = any(
                        file["extension"] in BLOCKED_MEDIA
                        and not is_auxiliary_archive(file.get("path") or file.get("name") or "")
                        for file in files
                    )
                    accepted = any(file["extension"] in TRANSFERABLE_MEDIA for file in files) and not blocked
                    return {
                        "files": files,
                        "file_count": total,
                        "returned_count": len(files),
                        "truncated": truncated,
                        "preview_available": accepted and not truncated,
                        "preview_reason": "official_incomplete" if truncated else ("official_file_list" if accepted else "no_mkv_mp4"),
                        "preview_source": "official",
                        "preview_source_label": "免解锁读取",
                        "share_title": str(data.get("share_title") or "")[:1000],
                        "resource_validate_status": str(data.get("resource_validate_status") or "")[:120],
                        "resource_validate_message": str(data.get("resource_validate_message") or "")[:500],
                    }
    try:
        return await fallback()
    except UnlockConfirmationRequired as exc:
        return {
            "files": [],
            "file_count": 0,
            "returned_count": 0,
            "truncated": False,
            "preview_available": False,
            "preview_reason": failure,
            "preview_source": "none",
            "preview_source_label": "免解锁预览未取得",
            "resource": exc.resource,
            "identity_warning": exc.resource.get("identity_warning", ""),
        }
