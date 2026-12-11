"""Convert oversized animated Emby images into static dashboard thumbnails.

The vendor image proxy already requests a 600x400 thumbnail, but Emby preserves
animated PNGs. Some library covers therefore return 9-11 MB APNG payloads even
though they render in a small dashboard card. This patch keeps the vendor cache
layout while normalising oversized animation frames to compact JPEG files.
"""

from __future__ import annotations

import io
import logging
import os
import threading

import httpx
from fastapi import Depends, Response
from PIL import Image

from app.core.deps import CurrentUser, require_login
from app.routers import proxy as proxy_module

logger = logging.getLogger(__name__)

_MAX_IMAGE_BYTES = 512 * 1024
_MAX_SIZE = (600, 400)
_JPEG_QUALITY = 82
_REQUEST_TIMEOUT = httpx.Timeout(connect=5.0, read=35.0, write=10.0, pool=5.0)
_IMAGE_LIMITS = httpx.Limits(max_connections=8, max_keepalive_connections=8)
_STABLE_VERSION = "stable-v485"
_INSTALLED = False
_CLIENT: httpx.Client | None = None
_IMAGE_SEMAPHORE = threading.BoundedSemaphore(6)
_STATE_LOCK = threading.Lock()
_IMAGE_LOCKS: dict[str, threading.Lock] = {}
_IMAGE_LOCKS_GUARD = threading.Lock()
_TARGET_ID_CACHE: dict[str, tuple[float, str]] = {}
_TARGET_ID_CACHE_TTL = 3600.0
_SMART_ORIGINAL = None


def _static_jpeg(content: bytes) -> tuple[bytes, str] | None:
    if len(content) <= _MAX_IMAGE_BYTES:
        return None
    try:
        with Image.open(io.BytesIO(content)) as image:
            image.seek(0)
            frame = image.copy()
        frame.thumbnail(_MAX_SIZE, Image.Resampling.LANCZOS)
        if frame.mode in ("RGBA", "LA") or "transparency" in frame.info:
            rgba = frame.convert("RGBA")
            background = Image.new("RGB", rgba.size, (16, 16, 16))
            background.paste(rgba, mask=rgba.getchannel("A"))
            frame = background
        elif frame.mode != "RGB":
            frame = frame.convert("RGB")
        output = io.BytesIO()
        frame.save(
            output,
            format="JPEG",
            quality=_JPEG_QUALITY,
            optimize=True,
            progressive=True,
        )
        converted = output.getvalue()
        if len(converted) >= len(content):
            return None
        return converted, "image/jpeg"
    except Exception as exc:
        logger.warning("[EP-IMAGE] static conversion failed: %s", exc)
        return None


def _response(content: bytes, content_type: str, version: str | None, cache_state: str) -> Response:
    if cache_state == "STALE":
        cache_control = "public, max-age=60, stale-while-revalidate=300"
        cdn_cache_control = "public, max-age=60"
    else:
        cache_control = "public, max-age=31536000, immutable"
        cdn_cache_control = "public, max-age=31536000"
    headers = {
        "Cache-Control": cache_control,
        "CDN-Cache-Control": cdn_cache_control,
        "X-Cache": cache_state,
    }
    if version:
        headers["ETag"] = f'"{version}"'
    return Response(content=content, media_type=content_type, headers=headers)


def _normalise(content: bytes, content_type: str, cache_path: str) -> tuple[bytes, str]:
    converted = _static_jpeg(content)
    if converted is None:
        return content, content_type
    static_content, static_type = converted
    try:
        proxy_module.save_cached_image(cache_path, static_content, static_type)
    except Exception as exc:
        logger.warning("[EP-IMAGE] cache rewrite failed: %s", exc)
    return static_content, static_type


def _stable_cache_path(item_id: str, img_type: str) -> str:
    return proxy_module.get_cache_path(item_id, img_type, _STABLE_VERSION)


def _remember_stable(item_id: str, img_type: str, content: bytes, content_type: str) -> None:
    stable_path = _stable_cache_path(item_id, img_type)
    if os.path.exists(stable_path):
        return
    try:
        proxy_module.save_cached_image(stable_path, content, content_type)
    except Exception as exc:
        logger.warning("[EP-IMAGE] stable cache write failed: %s", exc)


def _store_remote_image(
    cache_path: str,
    item_id: str,
    img_type: str,
    content: bytes,
    content_type: str,
) -> None:
    try:
        proxy_module.save_cached_image(cache_path, content, content_type)
    except Exception as exc:
        logger.warning("[EP-IMAGE] normal cache write failed: %s", exc)
    _remember_stable(item_id, img_type, content, content_type)


def _cached_stable(item_id: str, img_type: str) -> tuple[bytes, str] | None:
    try:
        return proxy_module.get_cached_image(_stable_cache_path(item_id, img_type))
    except Exception as exc:
        logger.warning("[EP-IMAGE] stable cache read failed: %s", exc)
        return None


def _client() -> httpx.Client:
    global _CLIENT
    if _CLIENT is None:
        with _STATE_LOCK:
            if _CLIENT is None:
                _CLIENT = httpx.Client(
                    timeout=_REQUEST_TIMEOUT,
                    limits=_IMAGE_LIMITS,
                    follow_redirects=True,
                )
    return _CLIENT


def _fetch_direct(item_id: str, img_type: str) -> tuple[int, bytes, str]:
    url = proxy_module.media_api._build_url(f"/Items/{item_id}/Images/{img_type}")
    params = {"maxHeight": 400, "maxWidth": 600, "quality": 90}
    with _IMAGE_SEMAPHORE:
        response = _client().get(
            url,
            params=params,
            headers=proxy_module.media_api._get_headers(),
        )
    return (
        response.status_code,
        response.content,
        response.headers.get("Content-Type", "image/jpeg"),
    )


def _resolve_target_id(item_id: str, img_type: str) -> str:
    if img_type.lower() != "primary":
        return item_id
    import time
    key = str(item_id or "").strip()
    now = time.monotonic()
    cached = _TARGET_ID_CACHE.get(key)
    if cached and (now - cached[0]) < _TARGET_ID_CACHE_TTL:
        return cached[1]
    try:
        resolved = str(proxy_module.get_real_image_id_robust(key) or key).strip() or key
    except Exception as exc:
        logger.debug("[EP-IMAGE] primary image target lookup skipped: %s", exc)
        return key
    if len(_TARGET_ID_CACHE) > 4096:
        _TARGET_ID_CACHE.clear()
    _TARGET_ID_CACHE[key] = (now, resolved)
    return resolved


def _lock_for(cache_path: str) -> threading.Lock:
    with _IMAGE_LOCKS_GUARD:
        lock = _IMAGE_LOCKS.get(cache_path)
        if lock is None:
            lock = threading.Lock()
            _IMAGE_LOCKS[cache_path] = lock
        return lock


def proxy_image_static_optimized(
    item_id: str,
    img_type: str,
    v: str = None,
    nocache: bool = False,
    user: CurrentUser = Depends(require_login),
):
    cache_path = proxy_module.get_cache_path(item_id, img_type, v)
    if not nocache:
        cached = proxy_module.get_cached_image(cache_path)
        if cached:
            content, content_type = cached
            content, content_type = _normalise(content, content_type, cache_path)
            _remember_stable(item_id, img_type, content, content_type)
            return _response(content, content_type, v, "HIT")

    with _lock_for(cache_path):
        if not nocache:
            cached = proxy_module.get_cached_image(cache_path)
            if cached:
                content, content_type = cached
                content, content_type = _normalise(content, content_type, cache_path)
                _remember_stable(item_id, img_type, content, content_type)
                return _response(content, content_type, v, "HIT")

        targets = [item_id]
        for target in targets:
            try:
                status, content, content_type = _fetch_direct(target, img_type)
            except Exception as exc:
                logger.warning("[EP-IMAGE] direct proxy request failed: %s", exc)
                break
            if status == 200 and content and content_type.startswith("image/"):
                content, content_type = _normalise(content, content_type, cache_path)
                _store_remote_image(
                    cache_path,
                    item_id,
                    img_type,
                    content,
                    content_type,
                )
                return _response(content, content_type, v, "MISS")
            if status == 404 and target == item_id:
                target_id = _resolve_target_id(item_id, img_type)
                if target_id != item_id and target_id not in targets:
                    targets.append(target_id)

        stable = _cached_stable(item_id, img_type)
        if stable:
            content, content_type = stable
            content, content_type = _normalise(content, content_type, cache_path)
            return _response(content, content_type, v, "STALE")

    logger.warning("[EP-IMAGE] no image available item=%s type=%s", item_id, img_type)
    return Response(status_code=404, headers={"Cache-Control": "no-store"})


def proxy_smart_image_resilient(
    item_id: str,
    name: str = "",
    year: str = "",
    type: str = "Primary",
    user: CurrentUser = Depends(require_login),
):
    """Prefer the bounded direct image client before the vendor smart proxy.

    For ``Primary`` poster requests on Episode/Season items (e.g. Top Series
    leaderboards), resolve to the parent Series ID first so vertical show
    posters are returned instead of 16:9 episode still thumbnails.
    """
    img_type = str(type or "Primary")
    target_id = _resolve_target_id(item_id, img_type) if img_type.lower() == "primary" else item_id
    direct = proxy_image_static_optimized(target_id, img_type, None, False, user)
    if direct.status_code != 404:
        return direct
    if target_id != item_id:
        direct = proxy_image_static_optimized(item_id, img_type, None, False, user)
        if direct.status_code != 404:
            return direct

    original = _SMART_ORIGINAL
    if original is not None:
        try:
            response = original(
                item_id=item_id,
                name=name,
                year=year,
                type=type,
                user=user,
            )
            if response is not None:
                return response
        except Exception as exc:
            logger.warning("[EP-IMAGE] smart fallback failed item=%s: %s", item_id, exc)

    stable = _cached_stable(item_id, img_type)
    if stable:
        content, content_type = stable
        return _response(content, content_type, None, "STALE")
    return direct


def install_image_proxy_speed_patch(app) -> bool:
    global _INSTALLED, _SMART_ORIGINAL
    if _INSTALLED:
        return True
    image_path = "/api/proxy/image/{item_id}/{img_type}"
    smart_path = "/api/proxy/smart_image"
    patched = 0
    for route in list(getattr(app, "routes", []) or []):
        path = getattr(route, "path", None)
        if path == image_path:
            route.endpoint = proxy_image_static_optimized
            dependant = getattr(route, "dependant", None)
            if dependant is not None:
                dependant.call = proxy_image_static_optimized
            patched += 1
        elif path == smart_path:
            if _SMART_ORIGINAL is None:
                _SMART_ORIGINAL = getattr(route, "endpoint", None)
            route.endpoint = proxy_smart_image_resilient
            dependant = getattr(route, "dependant", None)
            if dependant is not None:
                dependant.call = proxy_smart_image_resilient
            patched += 1
    if patched:
        proxy_module.proxy_image = proxy_image_static_optimized
        proxy_module.proxy_smart_image = proxy_smart_image_resilient
        print(f"[EP-IMAGE] static thumbnail patch installed routes={patched}", flush=True)
        _INSTALLED = True
        return True
    logger.error("[EP-IMAGE] proxy route not found")
    return False
