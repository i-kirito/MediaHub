"""Exclude selected Emby libraries from start/stop playback notifications.

The vendor notification service is bytecode-only.  This overlay adds an
admin-only library selector and wraps the one final playback notification
entrypoint, leaving request, login, risk, and library-arrival notifications
unchanged.
"""

from __future__ import annotations

import json
import logging
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from fastapi import Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

logger = logging.getLogger("uvicorn")

ROUTE_PATH = "/api/bot/playback-notify/libraries"
CONFIG_KEY = "playback_notify_excluded_library_ids"
_LIBRARY_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,256}$")
_DIRECTORY_TTL_SECONDS = 5 * 60.0
_ITEM_TTL_SECONDS = 5 * 60.0
_UNRESOLVED_ITEM_TTL_SECONDS = 60.0
_MAX_EXCLUDED_LIBRARIES = 250
_MAX_DIRECTORY_LIBRARIES = 1_000
_RUNTIME_LOCK = threading.RLock()
_RUNTIME_RESOLVER: "PlaybackLibraryResolver | None" = None
_INSTALLED = False


class ExcludedLibraryIdsPayload(BaseModel):
    """The stable Emby virtual-library IDs selected by an administrator."""

    model_config = ConfigDict(extra="forbid")

    excluded_library_ids: list[str] = Field(default_factory=list)

    @field_validator("excluded_library_ids", mode="before")
    @classmethod
    def normalize_ids(cls, value: Any) -> list[str]:
        return normalize_library_ids(value)


@dataclass(frozen=True)
class PlaybackLibrary:
    """A non-sensitive virtual-library descriptor used by the settings UI."""

    library_id: str
    name: str
    collection_type: str
    locations: tuple[str, ...]

    def as_public_dict(self) -> dict[str, str]:
        return {
            "id": self.library_id,
            "name": self.name,
            "collection_type": self.collection_type,
        }


def normalize_library_ids(value: Any) -> list[str]:
    """Validate, deduplicate, and stably order configured virtual-library IDs."""

    raw_values: Any = value
    if isinstance(raw_values, str):
        try:
            raw_values = json.loads(raw_values)
        except (TypeError, ValueError, json.JSONDecodeError):
            raw_values = []
    if raw_values is None:
        return []
    if not isinstance(raw_values, (list, tuple, set, frozenset)):
        raise ValueError("媒体库选择格式无效")

    values: list[str] = []
    seen: set[str] = set()
    for raw in raw_values:
        candidate = str(raw or "").strip()
        if not _LIBRARY_ID_RE.fullmatch(candidate):
            raise ValueError("媒体库标识无效")
        if candidate in seen:
            continue
        seen.add(candidate)
        values.append(candidate)
        if len(values) > _MAX_EXCLUDED_LIBRARIES:
            raise ValueError("最多可屏蔽 250 个媒体库")
    return values


def _as_mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _as_sequence(value: Any) -> Sequence[Any]:
    return value if isinstance(value, (list, tuple)) else ()


def _normalise_path(value: Any) -> str:
    """Normalize a media path for boundary-aware location matching."""

    path = str(value or "").strip().replace("\\", "/")
    if not path:
        return ""
    while "//" in path:
        path = path.replace("//", "/")
    if len(path) > 1:
        path = path.rstrip("/")
    return path.casefold()


def _path_has_prefix(path: str, prefix: str) -> bool:
    if not path or not prefix:
        return False
    if prefix == "/":
        return path.startswith("/")
    return path == prefix or path.startswith(f"{prefix}/")


def _response_payload(response: Any) -> Any:
    if int(getattr(response, "status_code", 500) or 500) != 200:
        raise RuntimeError("Emby 媒体库读取失败")
    payload = response.json() if hasattr(response, "json") else None
    if payload is None:
        raise RuntimeError("Emby 媒体库响应无效")
    return payload


def _media_get(media_api: Any, path: str, *, timeout: int) -> Any:
    try:
        return media_api.get(path, timeout=timeout)
    except TypeError:
        return media_api.get(path)


def _virtual_folders(payload: Any) -> list[PlaybackLibrary]:
    if isinstance(payload, Mapping):
        payload = payload.get("Items") or payload.get("items") or []
    libraries: list[PlaybackLibrary] = []
    seen: set[str] = set()
    for raw in _as_sequence(payload):
        folder = _as_mapping(raw)
        library_id = str(
            folder.get("ItemId")
            or folder.get("Id")
            or folder.get("id")
            or ""
        ).strip()
        if not _LIBRARY_ID_RE.fullmatch(library_id) or library_id in seen:
            continue
        seen.add(library_id)
        locations = tuple(
            path
            for path in (
                _normalise_path(location)
                for location in _as_sequence(folder.get("Locations"))
            )
            if path
        )
        libraries.append(
            PlaybackLibrary(
                library_id=library_id,
                name=str(folder.get("Name") or folder.get("name") or "未命名媒体库").strip()
                or "未命名媒体库",
                collection_type=str(
                    folder.get("CollectionType") or folder.get("collection_type") or ""
                ).strip(),
                locations=locations,
            )
        )
        if len(libraries) >= _MAX_DIRECTORY_LIBRARIES:
            break
    return sorted(libraries, key=lambda item: (item.name.casefold(), item.library_id))


def _playback_context(
    data: Any,
) -> tuple[Mapping[str, Any], Mapping[str, Any], Mapping[str, Any]]:
    payload = _as_mapping(data)
    session = _as_mapping(payload.get("Session")) or payload
    item = _as_mapping(payload.get("Item")) or _as_mapping(
        session.get("NowPlayingItem")
    )
    user = _as_mapping(payload.get("User")) or session
    return item, session, user


def _candidate_values(
    item: Mapping[str, Any],
    session: Mapping[str, Any],
    detail: Mapping[str, Any] | None = None,
) -> tuple[str, ...]:
    sources = (item, session, detail or {})
    values: list[str] = []
    for source in sources:
        for key in ("LibraryId", "LibraryItemId", "ParentId"):
            candidate = str(source.get(key) or "").strip()
            if candidate and candidate not in values:
                values.append(candidate)
    return tuple(values)


def _paths_from_sources(*sources: Mapping[str, Any]) -> tuple[str, ...]:
    paths: list[str] = []
    for source in sources:
        path = _normalise_path(source.get("Path"))
        if path and path not in paths:
            paths.append(path)
    return tuple(paths)


def _match_path_to_library(
    paths: Sequence[str],
    libraries: Sequence[PlaybackLibrary],
) -> str | None:
    """Return the unique deepest virtual library containing one supplied path."""

    matches: list[tuple[int, str]] = []
    for path in paths:
        for library in libraries:
            for location in library.locations:
                if _path_has_prefix(path, location):
                    matches.append((len(location), library.library_id))
    if not matches:
        return None
    longest = max(length for length, _ in matches)
    ids = {library_id for length, library_id in matches if length == longest}
    return next(iter(ids)) if len(ids) == 1 else None


class PlaybackLibraryResolver:
    """Resolve a playback payload to an Emby virtual-library ItemId.

    Emby webhook payloads are inconsistent: the item often lacks ``LibraryId``
    and ``ParentId`` is only the direct folder/season.  The resolver therefore
    uses a cached virtual-library directory and matches the detail/ancestor
    paths to the deepest configured media-library location.
    """

    def __init__(
        self,
        media_api: Any,
        *,
        now: Callable[[], float] = time.monotonic,
        directory_ttl_seconds: float = _DIRECTORY_TTL_SECONDS,
        item_ttl_seconds: float = _ITEM_TTL_SECONDS,
        unresolved_item_ttl_seconds: float = _UNRESOLVED_ITEM_TTL_SECONDS,
    ) -> None:
        self._media_api = media_api
        self._now = now
        self._directory_ttl_seconds = directory_ttl_seconds
        self._item_ttl_seconds = item_ttl_seconds
        self._unresolved_item_ttl_seconds = unresolved_item_ttl_seconds
        self._lock = threading.RLock()
        self._directory: tuple[PlaybackLibrary, ...] = ()
        self._directory_at = 0.0
        self._directory_loaded = False
        self._item_cache: dict[str, tuple[float, str | None]] = {}

    def invalidate_directory(self) -> None:
        with self._lock:
            self._directory_at = 0.0
            self._directory_loaded = False
            self._item_cache.clear()

    def libraries(self, *, force_refresh: bool = False) -> list[PlaybackLibrary]:
        now = self._now()
        with self._lock:
            if (
                not force_refresh
                and self._directory_loaded
                and now - self._directory_at < self._directory_ttl_seconds
            ):
                return list(self._directory)

        # Do not hold the resolver lock while Emby is slow. A concurrent cold
        # lookup may make one additional request, but never serializes playback
        # notifications behind a five-second network timeout.
        response = _media_get(
            self._media_api,
            "/Library/VirtualFolders",
            timeout=5,
        )
        libraries = _virtual_folders(_response_payload(response))
        with self._lock:
            self._directory = tuple(libraries)
            self._directory_at = now
            self._directory_loaded = True
            self._item_cache.clear()
            return list(self._directory)

    def resolve(self, data: Any) -> str | None:
        item, session, user = _playback_context(data)
        item_id = str(item.get("Id") or "").strip()
        try:
            libraries = self.libraries()
        except Exception as exc:
            logger.warning(
                "[EP-PLAYBACK-LIB] directory_lookup_failed err=%s",
                type(exc).__name__,
            )
            return None
        library_ids = {library.library_id for library in libraries}

        for candidate in _candidate_values(item, session):
            if candidate in library_ids:
                return candidate
        direct_path_match = _match_path_to_library(
            _paths_from_sources(item, session),
            libraries,
        )
        if direct_path_match:
            return direct_path_match
        if not item_id:
            return None

        now = self._now()
        with self._lock:
            cached = self._item_cache.get(item_id)
            if cached and cached[0] > now:
                return cached[1]

        result = self._resolve_item(
            item_id,
            session,
            user,
            libraries,
            library_ids,
        )
        ttl = self._item_ttl_seconds if result else self._unresolved_item_ttl_seconds
        with self._lock:
            self._item_cache[item_id] = (now + ttl, result)
        return result

    def _resolve_item(
        self,
        item_id: str,
        session: Mapping[str, Any],
        user: Mapping[str, Any],
        libraries: Sequence[PlaybackLibrary],
        library_ids: set[str],
    ) -> str | None:
        detail: Mapping[str, Any] = {}
        user_id = str(
            (
                session.get("UserId")
                if user is session
                else user.get("Id") or session.get("UserId")
            )
            or ""
        ).strip()
        if user_id:
            try:
                response = _media_get(
                    self._media_api,
                    f"/Users/{user_id}/Items/{item_id}",
                    timeout=2,
                )
                detail = _as_mapping(_response_payload(response))
            except Exception as exc:
                logger.info(
                    "[EP-PLAYBACK-LIB] detail_lookup_failed item=%s err=%s",
                    item_id,
                    type(exc).__name__,
                )

        for candidate in _candidate_values({}, session, detail):
            if candidate in library_ids:
                return candidate
        detail_path_match = _match_path_to_library(
            _paths_from_sources(detail),
            libraries,
        )
        if detail_path_match:
            return detail_path_match

        try:
            response = _media_get(
                self._media_api,
                f"/Items/{item_id}/Ancestors",
                timeout=2,
            )
            ancestors_raw = _response_payload(response)
            if isinstance(ancestors_raw, Mapping):
                ancestors_raw = (
                    ancestors_raw.get("Items") or ancestors_raw.get("items") or []
                )
            ancestors = [
                _as_mapping(raw) for raw in _as_sequence(ancestors_raw)
            ]
        except Exception as exc:
            logger.info(
                "[EP-PLAYBACK-LIB] ancestor_lookup_failed item=%s err=%s",
                item_id,
                type(exc).__name__,
            )
            return None

        for ancestor in ancestors:
            candidate = str(
                ancestor.get("LibraryId")
                or ancestor.get("LibraryItemId")
                or ancestor.get("Id")
                or ""
            ).strip()
            if candidate in library_ids:
                return candidate
        return _match_path_to_library(_paths_from_sources(*ancestors), libraries)


def _runtime_media_api() -> Any:
    from app.routers import users

    media_api = getattr(users, "media_api", None)
    if media_api is None:
        raise RuntimeError("Emby media API is unavailable")
    return media_api


def _runtime_resolver() -> PlaybackLibraryResolver:
    global _RUNTIME_RESOLVER
    media_api = _runtime_media_api()
    with _RUNTIME_LOCK:
        if (
            _RUNTIME_RESOLVER is None
            or getattr(_RUNTIME_RESOLVER, "_media_api", None) is not media_api
        ):
            _RUNTIME_RESOLVER = PlaybackLibraryResolver(media_api)
        return _RUNTIME_RESOLVER


def _excluded_library_ids(cfg: Any) -> set[str]:
    try:
        raw = cfg.get(CONFIG_KEY, [])
    except Exception:
        raw = []
    try:
        return set(normalize_library_ids(raw))
    except ValueError:
        logger.warning("[EP-PLAYBACK-LIB] invalid_exclusion_config_ignored")
        return set()


def _save_excluded_library_ids(cfg: Any, ids: Sequence[str]) -> list[str]:
    normalized = normalize_library_ids(ids)
    setter = getattr(cfg, "set", None)
    if not callable(setter):
        raise RuntimeError("机器人配置存储不可用")
    setter(CONFIG_KEY, normalized)
    return normalized


def _patch_playback_handler(
    notifier_class: type[Any],
    cfg: Any,
    resolver_factory: Callable[[], PlaybackLibraryResolver],
) -> bool:
    original = getattr(notifier_class, "on_playback_event", None)
    if not callable(original):
        raise RuntimeError("播放通知处理器不可用")
    if getattr(original, "__ep_playback_library_filter__", False):
        return False

    def filtered_on_playback_event(self: Any, data: Any, action: Any) -> Any:
        excluded = _excluded_library_ids(cfg)
        if excluded:
            try:
                library_id = resolver_factory().resolve(data)
            except Exception:
                logger.exception("[EP-PLAYBACK-LIB] resolve_unexpected_error")
                library_id = None
            if library_id in excluded:
                logger.info(
                    "[EP-PLAYBACK-LIB] notification_suppressed action=%s library=%s",
                    action,
                    library_id,
                )
                return None
            if library_id is None:
                logger.warning(
                    "[EP-PLAYBACK-LIB] library_unresolved action=%s fail_open=true",
                    action,
                )
        return original(self, data, action)

    filtered_on_playback_event.__ep_playback_library_filter__ = True  # type: ignore[attr-defined]
    filtered_on_playback_event.__ep_playback_library_filter_original__ = original  # type: ignore[attr-defined]
    notifier_class.on_playback_event = filtered_on_playback_event
    return True


def _route_methods(app: Any, path: str) -> set[str]:
    methods: set[str] = set()
    for route in getattr(app, "routes", ()) or ():
        if getattr(route, "path", None) == path:
            methods.update(getattr(route, "methods", None) or set())
    return methods


def install_playback_library_filter_patch(app: Any | None = None) -> bool:
    """Install the selector API and the runtime start/stop notification filter."""

    global _INSTALLED
    if app is None:
        from app.main import app as main_app

        app = main_app

    try:
        from app.core.config import cfg
        from app.core.deps import require_admin
        from app.services import bot_service

        notifier_class = getattr(bot_service, "NotificationBot")
        installed = _patch_playback_handler(
            notifier_class,
            cfg,
            _runtime_resolver,
        )

        methods = _route_methods(app, ROUTE_PATH)
        if "GET" not in methods:

            def get_playback_notify_libraries() -> JSONResponse:
                try:
                    resolver = _runtime_resolver()
                    libraries = resolver.libraries()
                except Exception as exc:
                    logger.warning(
                        "[EP-PLAYBACK-LIB] settings_library_list_failed err=%s",
                        type(exc).__name__,
                    )
                    return JSONResponse(
                        {"status": "error", "message": "媒体库列表暂不可读取，请稍后重试"},
                        status_code=503,
                        headers={"Cache-Control": "no-store"},
                    )
                return JSONResponse(
                    {
                        "status": "success",
                        "data": {
                            "libraries": [
                                library.as_public_dict() for library in libraries
                            ],
                            "excluded_library_ids": sorted(
                                _excluded_library_ids(cfg)
                            ),
                        },
                    },
                    headers={"Cache-Control": "no-store"},
                )

            app.add_api_route(
                ROUTE_PATH,
                get_playback_notify_libraries,
                methods=["GET"],
                dependencies=[Depends(require_admin)],
                include_in_schema=False,
                name="get_playback_notify_libraries",
            )

        if "POST" not in methods:

            def save_playback_notify_libraries(
                payload: ExcludedLibraryIdsPayload,
            ) -> JSONResponse:
                try:
                    excluded_ids = _save_excluded_library_ids(
                        cfg,
                        payload.excluded_library_ids,
                    )
                    return JSONResponse(
                        {
                            "status": "success",
                            "data": {
                                "excluded_library_ids": excluded_ids,
                            },
                        },
                        headers={"Cache-Control": "no-store"},
                    )
                except ValueError as exc:
                    return JSONResponse(
                        {"status": "error", "message": str(exc)},
                        status_code=422,
                        headers={"Cache-Control": "no-store"},
                    )
                except Exception:
                    logger.exception("[EP-PLAYBACK-LIB] settings_save_failed")
                    return JSONResponse(
                        {"status": "error", "message": "屏蔽规则保存失败"},
                        status_code=503,
                        headers={"Cache-Control": "no-store"},
                    )

            app.add_api_route(
                ROUTE_PATH,
                save_playback_notify_libraries,
                methods=["POST"],
                dependencies=[Depends(require_admin)],
                include_in_schema=False,
                name="save_playback_notify_libraries",
            )

        _INSTALLED = True
        app.state.ep_playback_library_filter_patch = "installed"
        logger.info(
            "[EP-PLAYBACK-LIB] patch_installed handler_wrapped=%s",
            installed,
        )
        print(
            f"[EP-PLAYBACK-LIB] patch_installed handler_wrapped={installed}",
            flush=True,
        )
        return True
    except Exception as exc:
        logger.exception("[EP-PLAYBACK-LIB] install_failed")
        try:
            app.state.ep_playback_library_filter_patch = "failed"
        except Exception:
            pass
        print(f"[EP-PLAYBACK-LIB] install_failed: {type(exc).__name__}", flush=True)
        return False


__all__ = [
    "CONFIG_KEY",
    "ExcludedLibraryIdsPayload",
    "PlaybackLibrary",
    "PlaybackLibraryResolver",
    "install_playback_library_filter_patch",
    "normalize_library_ids",
]
