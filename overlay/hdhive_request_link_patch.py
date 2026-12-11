"""Persist HDHive detail links for the request-admin cards.

The request page used to keep the resolved HDHive URL only on the browser
object. A refresh therefore removed the link and forced another search. This
small overlay stores the public HDHive detail URL/slug on the corresponding
overlay-owned ``hdhive_request_links`` table and exposes an admin-only
read/write endpoint.
"""

from __future__ import annotations

import logging
import re
import threading
from typing import Any, Literal
from urllib.parse import urlsplit, urlunsplit

from fastapi import Depends, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

ROUTE_PATH = "/api/manage/requests/hdhive-links"
_ALLOWED_HOSTS = frozenset({"re0.me", "www.re0.me", "hdhive.com", "www.hdhive.com"})
_SLUG_RE = re.compile(r"^[A-Za-z0-9._~-]{3,256}$")
_PATH_SLUG_RE = re.compile(r"^/(tv|movie)/([A-Za-z0-9._~-]{3,256})$")
_SCHEMA_LOCK = threading.Lock()


class HDHiveLinkPayload(BaseModel):
    tmdb_id: int = Field(..., gt=0)
    season: int = Field(default=0, ge=0)
    media_type: Literal["movie", "tv"] = "tv"
    media_url: str = Field(default="", max_length=2048)
    media_slug: str = Field(default="", max_length=512)


def _database():
    from app.core.database import SYSTEM_DB_PATH, get_db_connection

    return SYSTEM_DB_PATH, get_db_connection


def _ensure_table() -> bool:
    """Create the overlay-owned link table without touching vendor schemas."""

    db_path, get_db_connection = _database()
    with _SCHEMA_LOCK:
        connection = None
        try:
            connection = get_db_connection(db_path)
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS hdhive_request_links (
                    tmdb_id INTEGER NOT NULL,
                    season INTEGER NOT NULL DEFAULT 0,
                    media_type TEXT NOT NULL CHECK(media_type IN ('movie', 'tv')),
                    media_url TEXT NOT NULL DEFAULT '',
                    media_slug TEXT NOT NULL DEFAULT '',
                    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (tmdb_id, season)
                )
                """
            )
            connection.commit()
            return True
        except Exception:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    logger.debug(
                        "[EP-HDHIVE-LINK] schema_rollback_failed",
                        exc_info=True,
                    )
            logger.exception("[EP-HDHIVE-LINK] schema_init_failed")
            return False
        finally:
            if connection is not None:
                connection.close()


def normalize_hdhive_url(candidate: Any, media_type: str = "tv") -> str:
    """Return a safe HTTPS HDHive detail URL, or an empty string."""

    value = str(candidate or "").strip()
    if not value:
        return ""
    if value.startswith("/"):
        value = f"https://re0.me{value}"
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        return ""
    if (
        parsed.scheme.lower() != "https"
        or (parsed.hostname or "").lower() not in _ALLOWED_HOSTS
        or parsed.username is not None
        or parsed.password is not None
        or port not in {None, 443}
        or not parsed.path
    ):
        return ""
    match = _PATH_SLUG_RE.fullmatch(parsed.path)
    if not match or match.group(1) != media_type:
        return ""
    # The detail page itself is the durable identity; discard transient query
    # strings/fragments so tracking parameters cannot be persisted.
    return urlunsplit(("https", "re0.me", parsed.path.rstrip("/"), "", ""))


def normalize_hdhive_slug(candidate: Any, media_type: str = "tv") -> str:
    """Normalize a CMS slug while rejecting arbitrary URLs and paths."""

    value = str(candidate or "").strip()
    if not value:
        return ""
    if value.startswith(("http://", "https://", "/")):
        url = normalize_hdhive_url(value, media_type)
        if not url:
            return ""
        match = _PATH_SLUG_RE.fullmatch(urlsplit(url).path)
        return match.group(2) if match else ""
    value = value.strip("/")
    if "/" in value or not _SLUG_RE.fullmatch(value):
        return ""
    return value


def _canonical_link(
    media_type: Literal["movie", "tv"],
    media_url: Any,
    media_slug: Any,
) -> tuple[str, str]:
    url = normalize_hdhive_url(media_url, media_type)
    slug = normalize_hdhive_slug(media_slug, media_type)
    if url:
        match = _PATH_SLUG_RE.fullmatch(urlsplit(url).path)
        url_slug = match.group(2) if match else ""
        if slug and slug != url_slug:
            raise ValueError("影巢详情链接与媒体标识不一致")
        slug = url_slug
    elif slug:
        url = f"https://re0.me/{media_type}/{slug}"
    if not url or not slug:
        raise ValueError("影巢详情链接无效")
    return url, slug


def _read_links() -> list[dict[str, Any]]:
    if not _ensure_table():
        raise RuntimeError("影巢链接存储暂不可用")
    db_path, get_db_connection = _database()
    connection = None
    try:
        connection = get_db_connection(db_path)
        rows = connection.execute(
            """
            SELECT tmdb_id, season, media_type, media_url, media_slug
            FROM hdhive_request_links
            WHERE TRIM(COALESCE(media_url, '')) <> ''
               OR TRIM(COALESCE(media_slug, '')) <> ''
            """
        ).fetchall()
        results = []
        for row in rows:
            media_type = "movie" if row["media_type"] == "movie" else "tv"
            try:
                media_url, media_slug = _canonical_link(
                    media_type,
                    row["media_url"],
                    row["media_slug"],
                )
            except ValueError:
                logger.warning(
                    "[EP-HDHIVE-LINK] invalid_stored_link tmdb=%s season=%s",
                    row["tmdb_id"],
                    row["season"],
                )
                continue
            results.append(
                {
                    "tmdb_id": int(row["tmdb_id"]),
                    "season": int(row["season"] or 0),
                    "media_type": media_type,
                    "media_url": media_url,
                    "media_slug": media_slug,
                }
            )
        return results
    except Exception as exc:
        logger.exception("[EP-HDHIVE-LINK] read_failed")
        raise RuntimeError("影巢链接读取失败") from exc
    finally:
        if connection is not None:
            connection.close()


def _save_link(payload: HDHiveLinkPayload) -> dict[str, Any]:
    media_type = payload.media_type
    try:
        media_url, media_slug = _canonical_link(
            media_type,
            payload.media_url,
            payload.media_slug,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if not _ensure_table():
        raise HTTPException(status_code=503, detail="影巢链接存储暂不可用")

    db_path, get_db_connection = _database()
    connection = None
    try:
        connection = get_db_connection(db_path)
        request_exists = connection.execute(
            """
            SELECT 1
            FROM media_requests
            WHERE tmdb_id = ? AND season = ? AND media_type = ?
            LIMIT 1
            """,
            (payload.tmdb_id, payload.season, media_type),
        ).fetchone()
        if request_exists is None:
            raise HTTPException(status_code=404, detail="未找到对应求片工单")
        connection.execute(
            """
            INSERT INTO hdhive_request_links (
                tmdb_id, season, media_type, media_url, media_slug, updated_at
            ) VALUES (?, ?, ?, ?, ?, datetime('now', 'localtime'))
            ON CONFLICT(tmdb_id, season) DO UPDATE SET
                media_type = excluded.media_type,
                media_url = excluded.media_url,
                media_slug = excluded.media_slug,
                updated_at = excluded.updated_at
            """,
            (
                payload.tmdb_id,
                payload.season,
                media_type,
                media_url,
                media_slug,
            ),
        )
        connection.commit()
        return {
            "tmdb_id": payload.tmdb_id,
            "season": payload.season,
            "media_type": media_type,
            "media_url": media_url,
            "media_slug": media_slug,
        }
    except HTTPException:
        raise
    except Exception as exc:
        if connection is not None:
            try:
                connection.rollback()
            except Exception:
                logger.debug(
                    "[EP-HDHIVE-LINK] save_rollback_failed",
                    exc_info=True,
                )
        logger.exception(
            "[EP-HDHIVE-LINK] save_failed tmdb=%s season=%s",
            payload.tmdb_id,
            payload.season,
        )
        raise HTTPException(status_code=503, detail="影巢链接保存失败") from exc
    finally:
        if connection is not None:
            connection.close()


def install_hdhive_request_link_patch(app: Any | None = None) -> bool:
    """Install the admin-only link API and a startup schema migration."""

    if app is None:
        from app.main import app as main_app

        app = main_app

    existing_methods: set[str] = set()
    for route in getattr(app, "routes", ()):
        if getattr(route, "path", None) == ROUTE_PATH:
            existing_methods.update(getattr(route, "methods", None) or set())
    if {"GET", "POST"}.issubset(existing_methods):
        return False

    try:
        _ensure_table()
    except Exception:
        logger.exception("[EP-HDHIVE-LINK] initial_schema_check_failed")

    from app.core.deps import require_admin

    def get_links() -> JSONResponse:
        try:
            data = _read_links()
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        return JSONResponse(
            {"status": "success", "data": data},
            headers={"Cache-Control": "no-store"},
        )

    def save_link(payload: HDHiveLinkPayload) -> JSONResponse:
        return JSONResponse(
            {"status": "success", "data": _save_link(payload)},
            headers={"Cache-Control": "no-store"},
        )

    if "GET" not in existing_methods:
        app.add_api_route(
            ROUTE_PATH,
            get_links,
            methods=["GET"],
            dependencies=[Depends(require_admin)],
            include_in_schema=False,
            name="hdhive_request_links",
        )
    if "POST" not in existing_methods:
        app.add_api_route(
            ROUTE_PATH,
            save_link,
            methods=["POST"],
            dependencies=[Depends(require_admin)],
            include_in_schema=False,
            name="save_hdhive_request_link",
        )

    async def _startup_schema() -> None:
        if not _ensure_table():
            logger.error("[EP-HDHIVE-LINK] startup_schema_unavailable")

    app.add_event_handler("startup", _startup_schema)
    app.state.ep_hdhive_request_links = "installed"
    logger.info("[EP-HDHIVE-LINK] installed")
    return True


__all__ = [
    "HDHiveLinkPayload",
    "install_hdhive_request_link_patch",
    "normalize_hdhive_slug",
    "normalize_hdhive_url",
]
