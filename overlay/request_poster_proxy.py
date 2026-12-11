"""Same-origin, admin-only proxy for request posters."""

from __future__ import annotations

import hashlib
import logging
import re
import sqlite3
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import urlsplit

import requests
from fastapi import Depends, HTTPException, Path
from fastapi.responses import Response

logger = logging.getLogger(__name__)

ROUTE_PATH = "/api/manage/requests/poster/{media_type}/{tmdb_id}"
TMDB_API_BASE = "https://api.themoviedb.org/3"
TMDB_IMAGE_ORIGIN = "https://image.tmdb.org"
POSTER_CACHE_CONTROL = "private, max-age=86400, stale-while-revalidate=604800"
MAX_IMAGE_BYTES = 5 * 1024 * 1024
ALLOWED_IMAGE_TYPES = frozenset(
    {
        "image/avif",
        "image/jpeg",
        "image/png",
        "image/webp",
    }
)

_POSTER_FILE_RE = re.compile(
    r"^/[A-Za-z0-9._-]+\.(?:avif|jpe?g|png|webp)$",
    re.IGNORECASE,
)
_TMDB_IMAGE_PATH_RE = re.compile(
    r"^/t/p/(?:original|[wh]\d+)(/[A-Za-z0-9._-]+\.(?:avif|jpe?g|png|webp))$",
    re.IGNORECASE,
)


class PosterProxyError(RuntimeError):
    """Base error for a poster that cannot be proxied safely."""


class PosterNotFound(PosterProxyError):
    """No usable poster exists for the requested TMDB item."""


class PosterUpstreamError(PosterProxyError):
    """TMDB did not return a usable response."""


class PosterTooLarge(PosterProxyError):
    """The upstream poster exceeded the configured byte limit."""


@dataclass(frozen=True)
class PosterPayload:
    body: bytes
    content_type: str


def normalize_tmdb_image_url(raw_value: Any) -> str | None:
    """Return a canonical TMDB image URL, rejecting every other origin."""

    value = str(raw_value or "").strip()
    if not value:
        return None

    if value.startswith("/") and not value.startswith("//"):
        if _POSTER_FILE_RE.fullmatch(value):
            return f"{TMDB_IMAGE_ORIGIN}/t/p/w500{value}"
        match = _TMDB_IMAGE_PATH_RE.fullmatch(value)
        if match:
            return f"{TMDB_IMAGE_ORIGIN}{value}"
        return None

    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        return None
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or (parsed.hostname or "").lower() != "image.tmdb.org"
        or parsed.username is not None
        or parsed.password is not None
        or port not in {None, 80, 443}
        or parsed.query
        or parsed.fragment
        or not _TMDB_IMAGE_PATH_RE.fullmatch(parsed.path)
    ):
        return None
    return f"{TMDB_IMAGE_ORIGIN}{parsed.path}"


def _runtime_poster_path(media_type: str, tmdb_id: int) -> str | None:
    from app.core.database import SYSTEM_DB_PATH, get_db_connection

    connection = get_db_connection(SYSTEM_DB_PATH)
    try:
        row = connection.execute(
            """
            SELECT poster_path
            FROM media_requests
            WHERE tmdb_id = ?
              AND media_type = ?
              AND TRIM(COALESCE(poster_path, '')) <> ''
            ORDER BY updated_at DESC
            LIMIT 1
            """,
            (tmdb_id, media_type),
        ).fetchone()
        if row is None:
            return None
        try:
            return str(row["poster_path"] or "").strip() or None
        except (KeyError, TypeError):
            return str(row[0] or "").strip() or None
    finally:
        connection.close()


def _runtime_config() -> Mapping[str, Any]:
    from app.core.config import cfg

    return {
        "tmdb_api_key": cfg.get("tmdb_api_key"),
        "proxy_url": cfg.get("proxy_url"),
    }


class RequestPosterProxy:
    """Resolve and download one bounded poster without mutating request data."""

    def __init__(
        self,
        *,
        poster_path_reader: Callable[[str, int], str | None] | None = None,
        config_reader: Callable[[], Mapping[str, Any]] | None = None,
        http_get: Callable[..., Any] | None = None,
        max_image_bytes: int = MAX_IMAGE_BYTES,
    ) -> None:
        if max_image_bytes <= 0:
            raise ValueError("max_image_bytes must be positive")
        self._poster_path_reader = poster_path_reader or _runtime_poster_path
        self._config_reader = config_reader or _runtime_config
        self._http_get = http_get or requests.get
        self._max_image_bytes = max_image_bytes

    def fetch(self, media_type: str, tmdb_id: int) -> PosterPayload:
        if media_type not in {"movie", "tv"} or isinstance(tmdb_id, bool) or tmdb_id <= 0:
            raise ValueError("media_type and tmdb_id are invalid")

        config = dict(self._config_reader() or {})
        proxies = self._proxies(config)
        try:
            stored_path = self._poster_path_reader(media_type, tmdb_id)
        except (OSError, sqlite3.Error) as exc:
            logger.warning(
                "[REQUEST-POSTER] database_read_failed type=%s tmdb=%s err=%s",
                media_type,
                tmdb_id,
                type(exc).__name__,
            )
            stored_path = None
        stored_url = normalize_tmdb_image_url(stored_path)
        if stored_url:
            try:
                return self._download_image(stored_url, proxies)
            except PosterProxyError as exc:
                logger.info(
                    "[REQUEST-POSTER] stored_poster_failed type=%s tmdb=%s err=%s",
                    media_type,
                    tmdb_id,
                    type(exc).__name__,
                )

        refreshed_url = self._refresh_tmdb_url(
            media_type,
            tmdb_id,
            config,
            proxies,
        )
        return self._download_image(refreshed_url, proxies)

    @staticmethod
    def _proxies(config: Mapping[str, Any]) -> dict[str, str] | None:
        proxy = str(config.get("proxy_url") or "").strip()
        if not proxy:
            return None
        return {"http": proxy, "https": proxy}

    def _refresh_tmdb_url(
        self,
        media_type: str,
        tmdb_id: int,
        config: Mapping[str, Any],
        proxies: dict[str, str] | None,
    ) -> str:
        api_key = str(config.get("tmdb_api_key") or "").strip()
        if not api_key:
            raise PosterUpstreamError("TMDB API key is not configured")

        response = None
        try:
            response = self._http_get(
                f"{TMDB_API_BASE}/{media_type}/{tmdb_id}",
                params={
                    "api_key": api_key,
                    "language": "zh-CN",
                },
                proxies=proxies,
                timeout=(3.05, 8),
                allow_redirects=False,
            )
            if response.status_code == 404:
                raise PosterNotFound("TMDB item was not found")
            if response.status_code != 200:
                raise PosterUpstreamError(
                    f"TMDB metadata returned {response.status_code}"
                )
            payload = response.json()
        except PosterProxyError:
            raise
        except (requests.RequestException, ValueError) as exc:
            raise PosterUpstreamError("TMDB metadata request failed") from exc
        finally:
            if response is not None:
                close = getattr(response, "close", None)
                if callable(close):
                    close()

        poster_url = normalize_tmdb_image_url(
            payload.get("poster_path") if isinstance(payload, Mapping) else None
        )
        if not poster_url:
            raise PosterNotFound("TMDB item has no usable poster")
        return poster_url

    def _download_image(
        self,
        image_url: str,
        proxies: dict[str, str] | None,
    ) -> PosterPayload:
        safe_url = normalize_tmdb_image_url(image_url)
        if not safe_url:
            raise PosterNotFound("Poster URL is not a TMDB image")

        response = None
        try:
            response = self._http_get(
                safe_url,
                proxies=proxies,
                timeout=(3.05, 12),
                allow_redirects=False,
                stream=True,
            )
            if response.status_code in {404, 410}:
                raise PosterNotFound("Poster image was not found")
            if response.status_code != 200:
                raise PosterUpstreamError(
                    f"TMDB image returned {response.status_code}"
                )

            content_type = str(
                response.headers.get("content-type") or ""
            ).split(";", 1)[0].strip().lower()
            if content_type not in ALLOWED_IMAGE_TYPES:
                raise PosterUpstreamError("TMDB returned a non-raster payload")

            content_length = response.headers.get("content-length")
            if content_length:
                try:
                    if int(content_length) > self._max_image_bytes:
                        raise PosterTooLarge("Poster exceeds the byte limit")
                except ValueError:
                    raise PosterUpstreamError(
                        "TMDB returned an invalid content length"
                    ) from None

            body = bytearray()
            for chunk in response.iter_content(chunk_size=64 * 1024):
                if not chunk:
                    continue
                body.extend(chunk)
                if len(body) > self._max_image_bytes:
                    raise PosterTooLarge("Poster exceeds the byte limit")
            if not body:
                raise PosterNotFound("Poster image was empty")
            return PosterPayload(bytes(body), content_type)
        except PosterProxyError:
            raise
        except requests.RequestException as exc:
            raise PosterUpstreamError("TMDB image request failed") from exc
        finally:
            if response is not None:
                close = getattr(response, "close", None)
                if callable(close):
                    close()


def poster_response(payload: PosterPayload) -> Response:
    digest = hashlib.sha256(payload.body).hexdigest()
    return Response(
        content=payload.body,
        media_type=payload.content_type,
        headers={
            "Cache-Control": POSTER_CACHE_CONTROL,
            "Cross-Origin-Resource-Policy": "same-origin",
            "ETag": f'"{digest}"',
            "Vary": "Cookie",
            "X-Content-Type-Options": "nosniff",
        },
    )


def install_request_poster_proxy(app: Any) -> bool:
    """Register the protected route once on the supplied FastAPI app."""

    for route in getattr(app, "routes", ()):
        if (
            getattr(route, "path", None) == ROUTE_PATH
            and "GET" in (getattr(route, "methods", None) or set())
        ):
            return False

    from app.core.deps import require_admin

    service = RequestPosterProxy()

    def request_poster(
        media_type: Literal["movie", "tv"],
        tmdb_id: int = Path(..., gt=0),
    ) -> Response:
        try:
            return poster_response(service.fetch(media_type, tmdb_id))
        except PosterNotFound as exc:
            raise HTTPException(
                status_code=404,
                detail="封面不可用",
                headers={"Cache-Control": "no-store"},
            ) from exc
        except (PosterTooLarge, PosterUpstreamError) as exc:
            logger.warning(
                "[REQUEST-POSTER] proxy_failed type=%s tmdb=%s err=%s",
                media_type,
                tmdb_id,
                type(exc).__name__,
            )
            raise HTTPException(
                status_code=502,
                detail="封面读取失败",
                headers={"Cache-Control": "no-store"},
            ) from exc

    app.add_api_route(
        ROUTE_PATH,
        request_poster,
        methods=["GET"],
        dependencies=[Depends(require_admin)],
        include_in_schema=False,
        name="request_poster_proxy",
        response_class=Response,
    )
    app.state.request_poster_proxy = "installed"
    return True


__all__ = [
    "MAX_IMAGE_BYTES",
    "POSTER_CACHE_CONTROL",
    "PosterNotFound",
    "PosterPayload",
    "PosterProxyError",
    "PosterTooLarge",
    "PosterUpstreamError",
    "RequestPosterProxy",
    "install_request_poster_proxy",
    "normalize_tmdb_image_url",
    "poster_response",
]
