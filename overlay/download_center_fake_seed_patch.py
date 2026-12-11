"""Admin-only, read-only fake-seed detection for qBittorrent clients.

A library organizer can leave a qBittorrent task tagged as ``已整理`` after
its files have moved or disappeared.  This bridge compares only those tasks'
wanted file inventories with an explicitly allowlisted, read-only media mount.
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from fastapi import Depends
from fastapi.responses import JSONResponse


logger = logging.getLogger(__name__)

ROUTE_PATH = "/api/download-center/fake-seeds"
MEDIA_ROOTS_ENV = "EP_FAKE_SEED_MEDIA_ROOTS"
DEFAULT_MEDIA_ROOTS = ("/media",)
MAX_CLIENTS = 20
MAX_TASKS_PER_CLIENT = 10_000
MAX_CANDIDATES_PER_CLIENT = 250
MAX_TOTAL_CANDIDATES = 500
SCAN_DEADLINE_SECONDS = 45.0
ORGANIZED_TAG = "已整理"


_UP_STATES = frozenset(
    {
        "uploading",
        "stalledup",
        "queuedup",
        "pausedup",
        "stoppedup",
        "checkingup",
        "forcedup",
    }
)
_MISSING_STATES = frozenset({"missingfiles", "missing_files"})


class FakeSeedDetectionError(RuntimeError):
    """A safe, user-facing detector failure."""


def _bounded_int(value: Any, *, minimum: int = 0) -> int:
    try:
        result = int(value or 0)
    except (TypeError, ValueError, OverflowError):
        return minimum
    return max(minimum, result)


def _bounded_float(value: Any, *, minimum: float = 0.0) -> float:
    try:
        result = float(value or 0)
    except (TypeError, ValueError, OverflowError):
        return minimum
    return max(minimum, result)


def _media_roots(raw: str | None = None) -> tuple[Path, ...]:
    """Return existing absolute allowlist roots, with stable deduplication."""

    values = (
        str(raw).split(os.pathsep)
        if raw is not None
        else str(os.getenv(MEDIA_ROOTS_ENV, os.pathsep.join(DEFAULT_MEDIA_ROOTS))).split(
            os.pathsep
        )
    )
    roots: list[Path] = []
    seen: set[str] = set()
    for value in values:
        text = str(value or "").strip()
        if not text or not os.path.isabs(text):
            continue
        try:
            root = Path(os.path.realpath(text))
        except (OSError, ValueError):
            continue
        key = os.fspath(root)
        if key in seen or not root.is_dir():
            continue
        seen.add(key)
        roots.append(root)
    return tuple(roots)


def _path_within_roots(value: Any, roots: Sequence[Path]) -> Path | None:
    """Resolve a qB path and reject traversal/symlink escapes from the mount."""

    text = str(value or "").strip()
    if not text or "\x00" in text or not os.path.isabs(text):
        return None
    try:
        candidate = Path(os.path.realpath(text))
    except (OSError, ValueError):
        return None
    for root in roots:
        try:
            canonical_root = os.path.realpath(os.fspath(root))
            if os.path.commonpath((canonical_root, os.fspath(candidate))) == canonical_root:
                return candidate
        except (OSError, ValueError):
            continue
    return None


def _is_completed_candidate(task: Mapping[str, Any]) -> bool:
    state = str(task.get("state") or "").strip().casefold()
    progress = _bounded_float(task.get("progress"))
    return state in _UP_STATES or state in _MISSING_STATES or progress >= 0.999


def _task_tags(task: Mapping[str, Any]) -> set[str]:
    raw = task.get("tags")
    if isinstance(raw, str):
        values = raw.split(",")
    elif isinstance(raw, Sequence) and not isinstance(raw, (bytes, bytearray)):
        values = raw
    else:
        values = ()
    return {
        str(value).strip().casefold()
        for value in values
        if str(value).strip()
    }


def _has_tag(task: Mapping[str, Any], tag: str) -> bool:
    return str(tag).strip().casefold() in _task_tags(task)


def _public_status(task: Mapping[str, Any]) -> str:
    state = str(task.get("state") or "").strip().casefold()
    if state in _MISSING_STATES:
        return "error"
    if state in _UP_STATES:
        return "seeding"
    return "completed"


def _response_json(response: Any, label: str) -> Any:
    status_code = _bounded_int(getattr(response, "status_code", 200))
    if status_code != 200:
        raise FakeSeedDetectionError(f"{label}读取失败")
    try:
        return response.json()
    except Exception as exc:
        raise FakeSeedDetectionError(f"{label}响应无效") from exc


def _qb_get_json(
    client_session: Any,
    path: str,
    *,
    params: Mapping[str, Any] | None = None,
    timeout: int,
) -> Any:
    base_url = str(client_session.config.get("base_url") or "").rstrip("/")
    if not base_url:
        raise FakeSeedDetectionError("下载器地址不可用")
    response = client_session.session.get(
        f"{base_url}{path}",
        params=dict(params or {}),
        timeout=timeout,
    )
    return _response_json(response, "qBittorrent")


def _wanted_files(files: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [
        dict(item)
        for item in files
        if _bounded_int(item.get("priority"), minimum=0) > 0
    ]


def _wanted_file_path(
    task: Mapping[str, Any],
    item: Mapping[str, Any],
    roots: Sequence[Path],
) -> Path | None:
    name = str(item.get("name") or "").strip().replace("\\", "/")
    if not name or name.startswith("/") or "\x00" in name:
        return None
    normalized = os.path.normpath(name)
    if normalized in {"", ".", ".."} or normalized.startswith(f"..{os.sep}"):
        return None
    save_path = str(task.get("save_path") or "").strip()
    if not save_path:
        return None
    return _path_within_roots(os.path.join(save_path, normalized), roots)


def _result_base(
    client: Mapping[str, Any],
    task: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "client_id": _bounded_int(client.get("id")),
        "client_name": str(client.get("name") or "qBittorrent")[:128],
        "task_id": str(task.get("hash") or "")[:128],
        "name": str(task.get("name") or "未知任务")[:512],
        "status": _public_status(task),
        "raw_status": str(task.get("state") or "")[:64],
        "progress": round(_bounded_float(task.get("progress")) * 100, 2),
        "size": _bounded_int(task.get("total_size") or task.get("size")),
        "content_path": str(task.get("content_path") or "")[:2048],
        "file_count": 0,
        "missing_file_count": 0,
        "missing_bytes": 0,
        "confidence": "confirmed",
    }


def _inspect_candidate(
    service: Any,
    client: Mapping[str, Any],
    task: Mapping[str, Any],
    roots: Sequence[Path],
) -> tuple[dict[str, Any] | None, bool]:
    """Return ``(confirmed_result, verified)`` for one organized torrent."""

    if not _has_tag(task, ORGANIZED_TAG):
        return None, False

    result = _result_base(client, task)
    raw_state = str(task.get("state") or "").strip().casefold()
    task_id = result["task_id"]
    if not task_id:
        return None, False

    try:
        detail = service.task_detail(_bounded_int(client.get("id")), task_id)
        if not isinstance(detail, Mapping) or not isinstance(detail.get("files"), list):
            raise FakeSeedDetectionError("qBittorrent 文件列表响应无效")
        files = [
            dict(item)
            for item in detail["files"]
            if isinstance(item, Mapping)
        ]
    except Exception as exc:
        logger.info(
            "[下载中心] 假种文件详情无法核验 client_id=%s task=%s error=%s",
            _bounded_int(client.get("id")),
            task_id[:8],
            type(exc).__name__,
        )
        if raw_state in _MISSING_STATES:
            result.update(
                {
                    "reason_code": "qb_missing_files_state",
                    "reason": "qBittorrent 已标记文件丢失",
                }
            )
            return result, True
        return None, False

    wanted = _wanted_files(files)
    result["file_count"] = len(wanted)
    if raw_state in _MISSING_STATES and not roots:
        result.update(
            {
                "reason_code": "qb_missing_files_state",
                "reason": "qBittorrent 已标记文件丢失",
                "missing_file_count": len(wanted),
                "missing_bytes": sum(_bounded_int(item.get("size")) for item in wanted),
            }
        )
        return result, True
    if not roots or not wanted:
        return None, False

    missing_count = 0
    missing_bytes = 0
    checked_count = 0
    for item in wanted:
        path = _wanted_file_path(task, item, roots)
        if path is None:
            return None, False
        checked_count += 1
        expected_size = _bounded_int(item.get("size"))
        try:
            actual_size = path.stat().st_size
            is_file = path.is_file()
        except (FileNotFoundError, NotADirectoryError):
            actual_size = 0
            is_file = False
        except PermissionError:
            try:
                from .media_stat import query
                is_file, actual_size = query(path)
            except (OSError, ValueError, KeyError):
                return None, False
        except OSError:
            return None, False
        if not is_file or actual_size < expected_size:
            missing_count += 1
            missing_bytes += max(0, expected_size - actual_size)

    if checked_count != len(wanted):
        return None, False
    if missing_count == 0:
        result.update(
            {
                "reason_code": "healthy",
                "reason": "真实文件完整",
                "missing_file_count": 0,
                "missing_bytes": 0,
                "has_files": True,
                "delete_files": False,
            }
        )
        return result, True

    all_missing = missing_count == len(wanted)
    result.update(
        {
            "reason_code": (
                "all_files_missing" if all_missing else "partial_files_missing"
            ),
            "reason": "文件全部缺失" if all_missing else "部分文件缺失",
            "missing_file_count": missing_count,
            "missing_bytes": missing_bytes,
            "has_files": not all_missing,
            "delete_files": False,
        }
    )
    return result, True


def _stale_item_if_matched(
    client: Mapping[str, Any],
    task: Mapping[str, Any],
    now: float,
) -> dict[str, Any] | None:
    """Reuse download_cleanup.reason() so preview matches cleanup execution 1:1."""

    try:
        from overlay.download_cleanup import reason as cleanup_stale_reason
    except Exception:
        return None
    why = cleanup_stale_reason(task, 0, now)
    if not why:
        return None
    item = _result_base(client, task)
    item.update(
        {
            "status": "stalled",
            "reason_code": "stale_timeout" if "30天" in why else "stale_inactive",
            "reason": why,
            "delete_files": True,
        }
    )
    return item


def _scan_qb_client(
    service: Any,
    public_client: Mapping[str, Any],
    roots: Sequence[Path],
    *,
    remaining_candidate_budget: int,
    deadline: float,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], int, int, int]:
    client_id = _bounded_int(public_client.get("id"))
    config = service.get_client(client_id, True)
    if not isinstance(config, Mapping) or not config.get("enabled"):
        raise FakeSeedDetectionError("下载器不存在或未启用")
    if str(config.get("client_type") or "").casefold() != "qbittorrent":
        raise FakeSeedDetectionError("仅支持 qBittorrent 假种检测")

    client_session = service._connect(dict(config))
    payload = _qb_get_json(
        client_session,
        "/api/v2/torrents/info",
        params={"filter": "all"},
        timeout=15,
    )
    if not isinstance(payload, list):
        raise FakeSeedDetectionError("qBittorrent 任务列表响应无效")
    if len(payload) > MAX_TASKS_PER_CLIENT:
        raise FakeSeedDetectionError("下载任务数量超过安全检测上限")

    tasks = [dict(item) for item in payload if isinstance(item, Mapping)]
    now = time.time()
    candidates = [
        task
        for task in tasks
        if _is_completed_candidate(task) and _has_tag(task, ORGANIZED_TAG)
    ]
    stale_items: list[dict[str, Any]] = []
    for task in tasks:
        if _is_completed_candidate(task) and _has_tag(task, ORGANIZED_TAG):
            continue
        stale = _stale_item_if_matched(public_client, task, now)
        if stale is not None:
            stale_items.append(stale)

    allowed_candidates = min(
        MAX_CANDIDATES_PER_CLIENT,
        max(0, remaining_candidate_budget),
    )
    if len(candidates) > allowed_candidates:
        raise FakeSeedDetectionError("已整理任务数量超过单次安全检测上限")
    results: list[dict[str, Any]] = []
    healthy_items: list[dict[str, Any]] = []
    unverified = 0
    unverified_details = []
    for index, task in enumerate(candidates):
        remaining_seconds = deadline - time.monotonic()
        if remaining_seconds <= 0:
            unverified += len(candidates) - index
            unverified_details.extend({"name": str(item.get("name") or "未知任务"), "message": "本次核验超时，尚未检查，请重试"} for item in candidates[index:])
            break
        result, verified = _inspect_candidate(
            service,
            public_client,
            task,
            roots,
        )
        if result is not None:
            if result.get("reason_code") == "healthy":
                healthy_items.append(result)
            else:
                results.append(result)
        if not verified:
            unverified += 1
            unverified_details.append({"name": str(task.get("name") or "未知任务"), "message": "无法核验：请检查文件列表、路径或媒体读取权限"})

    client_summary = {
        "id": client_id,
        "name": str(public_client.get("name") or "qBittorrent")[:128],
        "client_type": "qbittorrent",
        "scanned": True,
        "total_tasks": len(tasks),
        "candidate_count": len(candidates),
        "confirmed_count": len(results),
        "healthy_count": len(healthy_items),
        "stale_count": len(stale_items),
        "unverified_details": unverified_details,
    }
    return client_summary, results, healthy_items, stale_items, tasks, len(candidates), unverified, len(tasks)


def detect_fake_seeds(
    service: Any,
    *,
    roots: Sequence[Path] | None = None,
) -> dict[str, Any]:
    """Scan enabled qBittorrent clients without changing any torrent state."""

    checked_roots = tuple(roots) if roots is not None else _media_roots()
    deadline = time.monotonic() + SCAN_DEADLINE_SECONDS
    public_clients = [
        dict(client)
        for client in (service.list_clients(False) or [])
        if isinstance(client, Mapping)
        and client.get("enabled")
        and str(client.get("client_type") or "").casefold() == "qbittorrent"
    ]
    if len(public_clients) > MAX_CLIENTS:
        raise FakeSeedDetectionError("下载器数量超过安全检测上限")

    clients: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []
    healthy_items: list[dict[str, Any]] = []
    stale_items: list[dict[str, Any]] = []
    all_raw_tasks: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    scanned_tasks = 0
    total_tasks = 0
    unverified_tasks = 0
    candidate_tasks = 0
    for public_client in public_clients:
        client_id = _bounded_int(public_client.get("id"))
        client_name = str(public_client.get("name") or "qBittorrent")[:128]
        try:
            summary, found, healthy_found, stale_found, raw_tasks, task_count, unverified, client_total = _scan_qb_client(
                service,
                public_client,
                checked_roots,
                remaining_candidate_budget=MAX_TOTAL_CANDIDATES - candidate_tasks,
                deadline=deadline,
            )
            clients.append(summary)
            errors.extend({"client_id": client_id, "name": item["name"], "message": item["message"]} for item in summary.get("unverified_details", []))
            results.extend(found)
            healthy_items.extend(healthy_found)
            stale_items.extend(stale_found)
            all_raw_tasks.extend(raw_tasks)
            scanned_tasks += task_count
            total_tasks += client_total
            unverified_tasks += unverified
            candidate_tasks += summary["candidate_count"]
        except Exception as exc:
            logger.warning(
                "[下载中心] 假种检测失败 client_id=%s error=%s",
                client_id,
                type(exc).__name__,
            )
            clients.append(
                {
                    "id": client_id,
                    "name": client_name,
                    "client_type": "qbittorrent",
                    "scanned": False,
                    "total_tasks": 0,
                    "candidate_count": 0,
                    "confirmed_count": 0,
                    "healthy_count": 0,
                    "stale_count": 0,
                }
            )
            errors.append(
                {
                    "client_id": client_id,
                    "name": client_name,
                    "message": (
                        str(exc)
                        if isinstance(exc, FakeSeedDetectionError)
                        else "检测失败，请稍后重试"
                    ),
                }
            )

    try:
        from overlay.download_cleanup import scan_empty_dirs
        empty_dirs = scan_empty_dirs(all_raw_tasks)
    except Exception:
        empty_dirs = []

    all_missing = sum(
        item.get("reason_code") == "all_files_missing" for item in results
    )
    partial_missing = sum(
        item.get("reason_code") == "partial_files_missing" for item in results
    )
    qb_reported_missing = sum(
        item.get("reason_code") == "qb_missing_files_state" for item in results
    )
    healthy = len(healthy_items) if healthy_items else max(0, candidate_tasks - len(results) - unverified_tasks)
    sort_key = lambda item: (item["client_name"].casefold(), item["name"].casefold())
    return {
        "clients": clients,
        "results": sorted(results, key=sort_key),
        "healthy_items": sorted(healthy_items, key=sort_key),
        "stale_items": sorted(stale_items, key=sort_key),
        "empty_dirs": empty_dirs,
        "summary": {
            "client_count": len(public_clients),
            "scanned_clients": sum(1 for client in clients if client["scanned"]),
            "total_tasks": total_tasks,
            "scanned_tasks": scanned_tasks,
            "candidate_tasks": candidate_tasks,
            "organized_tasks": candidate_tasks,
            "confirmed_fake_seeds": len(results),
            "all_missing": all_missing,
            "partial_missing": partial_missing,
            "qb_reported_missing": qb_reported_missing,
            "stale_tasks": len(stale_items),
            "empty_dirs": len(empty_dirs),
            "empty_dirs_writable": all(item.get("writable", False) for item in empty_dirs) if empty_dirs else True,
            "actionable_tasks": len(results) + len(stale_items) + len(empty_dirs),
            "healthy": healthy,
            "unverified_tasks": unverified_tasks,
            "filesystem_available": bool(checked_roots),
        },
        "errors": errors,
        "generated_at": int(time.time()),
    }


def _route_methods(app: Any, path: str) -> set[str]:
    methods: set[str] = set()
    for route in getattr(app, "routes", ()) or ():
        if getattr(route, "path", None) == path:
            methods.update(getattr(route, "methods", None) or ())
    return methods


def install_download_center_fake_seed_patch(app: Any | None = None) -> bool:
    """Register the admin-only detector route once."""

    try:
        from app.core.deps import require_admin
        from app.services import downloader_service

        if app is None:
            from app.main import app as main_app

            app = main_app
        if "GET" not in _route_methods(app, ROUTE_PATH):

            def fake_seeds() -> JSONResponse:
                try:
                    payload = detect_fake_seeds(downloader_service)
                    return JSONResponse(
                        {"status": "success", "data": payload},
                        headers={"Cache-Control": "no-store"},
                    )
                except Exception:
                    logger.exception("[下载中心] 假种检测服务失败")
                    return JSONResponse(
                        {"status": "error", "message": "已整理文件核验暂不可用"},
                        status_code=503,
                        headers={"Cache-Control": "no-store"},
                    )

            app.add_api_route(
                ROUTE_PATH,
                fake_seeds,
                methods=["GET"],
                dependencies=[Depends(require_admin)],
                include_in_schema=False,
                name="download_center_fake_seeds",
            )

        from overlay.cleanup_history_api import install
        install(app)
        app.state.ep_download_center_fake_seed_patch = "installed"
        return True
    except Exception:
        logger.exception("[下载中心] 假种检测补丁安装失败")
        try:
            app.state.ep_download_center_fake_seed_patch = "failed"
        except Exception:
            pass
        return False


__all__ = [
    "FakeSeedDetectionError",
    "ROUTE_PATH",
    "detect_fake_seeds",
    "install_download_center_fake_seed_patch",
]
