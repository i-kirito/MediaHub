"""115 naming, CMS/STRM ingestion and Emby refresh for quark115."""

from __future__ import annotations

import os
import re
import sqlite3
import time
from typing import Any

import httpx

from overlay.refiner_engine.config import settings

CMS_DB = "/cms-config/cms-online.db"
STRM_ROOT = os.environ.get("EP_115_STRM_BASE_URL", "")
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

QUALITY_RE = re.compile(r"(2160p|1080p|720p|480p|4K)", re.IGNORECASE)
SOURCE_RE = re.compile(
    r"(WEB-?DL|WEB-?Rip|BluRay|BDRip|HDTV|ADWeb|Remux|UHD)", re.IGNORECASE
)


class IngestError(RuntimeError):
    pass


def detect_quality(filename: str) -> str:
    quality = QUALITY_RE.search(str(filename or ""))
    source = SOURCE_RE.search(str(filename or ""))
    parts = []
    if quality:
        parts.append(quality.group(1).replace("4K", "2160p"))
    if source:
        parts.append(source.group(1))
    return ".".join(parts) or "WEB-DL"


def build_dst(series_name: str, season: int, episode: int, src_name: str) -> str:
    ext = os.path.splitext(str(src_name or ""))[1].lower() or ".mkv"
    quality = detect_quality(src_name)
    return f"{series_name} - S{int(season):02d}E{int(episode):02d} - {quality}{ext}"


def _client() -> httpx.Client:
    kwargs: dict[str, Any] = {"timeout": 30, "verify": False}
    if settings.proxy:
        kwargs["proxy"] = settings.proxy
    return httpx.Client(headers={"Cookie": settings.cloud115_cookie, "User-Agent": UA}, **kwargs)


def _get(path: str, params: dict | None = None) -> dict:
    try:
        with _client() as client:
            response = client.get(path, params=params)
        data = response.json() if response.content else {}
        if not isinstance(data, dict):
            raise IngestError("115 返回格式异常")
        return data
    except httpx.HTTPError as exc:
        raise IngestError(f"115 请求失败：{exc.__class__.__name__}") from None


def list_dir(cid: str, limit: int = 115, offset: int = 0) -> list[dict]:
    payload = _get(
        "https://webapi.115.com/files",
        {
            "aid": 1, "cid": str(cid or "0"), "o": "file_name", "asc": 1,
            "offset": max(0, offset), "limit": max(1, min(limit, 115)),
            "show_dir": 1, "format": "json",
        },
    )
    rows = payload.get("data") if isinstance(payload.get("data"), list) else []
    return [row for row in rows if isinstance(row, dict)]


def list_all(cid: str, max_pages: int = 12) -> list[dict]:
    rows: list[dict] = []
    for page in range(max_pages):
        chunk = list_dir(cid, limit=115, offset=page * 115)
        rows.extend(chunk)
        if len(chunk) < 115:
            break
    return rows


def create_folder(parent_cid: str, name: str) -> str:
    try:
        with _client() as client:
            response = client.post(
                "https://webapi.115.com/files/add",
                data={"pid": str(parent_cid or "0"), "cname": name},
            )
        payload = response.json() if response.content else {}
    except httpx.HTTPError as exc:
        raise IngestError(f"115 建目录失败：{exc.__class__.__name__}") from None
    if not payload.get("state"):
        raise IngestError(str(payload.get("error") or "115 建目录失败"))
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    return str(data.get("cid") or data.get("file_id") or "")


def wait_file(cid: str, name: str, size: int, timeout: float = 2400.0, cancel=None) -> dict:
    deadline = time.monotonic() + max(30.0, timeout)
    last_count = -1
    while time.monotonic() < deadline:
        if cancel and cancel():
            raise IngestError("任务已取消")
        rows = list_all(cid)
        last_count = len(rows)
        for row in rows:
            if str(row.get("n") or "") != name:
                continue
            if int(row.get("s") or 0) == int(size or 0):
                return row
        time.sleep(5)
    raise IngestError(f"等待 115 上传完成超时（目录可见 {last_count} 项）")


# -- CMS -----------------------------------------------------------------
def cms_lookup(path: str) -> dict | None:
    try:
        with sqlite3.connect(CMS_DB, timeout=30) as conn:
            row = conn.execute(
                "select fid,name,is_dir,pick_code,sha1,size from cloud_data where full_y_path=?",
                (path,),
            ).fetchone()
    except sqlite3.Error:
        return None
    if not row:
        return None
    return {
        "fid": str(row[0] or ""), "name": row[1] or "", "is_dir": bool(row[2]),
        "pc": row[3] or "", "sha1": row[4] or "", "size": int(row[5] or 0),
    }


def cms_upsert(record: dict) -> tuple[int, str]:
    columns = [
        "fid", "name", "f_modify_time", "pid", "p_name", "full_y_path",
        "pick_code", "sha1", "size", "is_dir", "is_media_dir", "suffix",
        "thumb", "local_name", "local_path", "action", "status", "sync_time",
        "desc", "create_time", "last_update_time",
    ]
    values = [record.get(key) for key in columns]
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    with sqlite3.connect(CMS_DB, timeout=30) as conn:
        row = conn.execute(
            "select id from cloud_data where full_y_path=?", (record["full_y_path"],)
        ).fetchone()
        if row:
            conn.execute(
                f"update cloud_data set {','.join(key + '=?' for key in columns)} where id=?",
                values + [row[0]],
            )
            row_id, action = row[0], "updated"
        else:
            conn.execute(
                f"insert into cloud_data ({','.join(columns)}) values ({','.join('?' * len(columns))})",
                values,
            )
            row_id = conn.execute("select last_insert_rowid()").fetchone()[0]
            action = "inserted"
        conn.commit()
    return int(row_id), action


def write_strm(season_local_path: str, dst_name: str, pick_code: str) -> str:
    stem = os.path.splitext(dst_name)[0]
    ext = os.path.splitext(dst_name)[1].lstrip(".") or "mkv"
    strm_path = os.path.join(season_local_path, f"{stem}.strm")
    os.makedirs(season_local_path, exist_ok=True)
    content = f"{STRM_ROOT}/d/{pick_code}.{ext}?/{dst_name}\n"
    with open(strm_path, "w", encoding="utf-8") as handle:
        handle.write(content)
    return strm_path


# -- Emby ----------------------------------------------------------------
def _emby_base() -> str:
    host = str(settings.emby_host or "http://127.0.0.1:8096").rstrip("/")
    if host.endswith("/emby"):
        host = host[:-5]
    return host


def _emby_get(path: str, params: dict | None = None) -> dict:
    try:
        with httpx.Client(timeout=25, verify=False) as client:
            response = client.get(
                f"{_emby_base()}/emby/{path}",
                params=params or {},
                headers={"X-Emby-Token": settings.emby_api_key},
            )
        if response.status_code >= 400:
            raise IngestError(f"Emby 请求失败：HTTP {response.status_code}")
        return response.json() if response.content else {}
    except httpx.HTTPError as exc:
        raise IngestError(f"Emby 请求失败：{exc.__class__.__name__}") from None


def series_info(series_id: str) -> dict:
    # This Emby build routes ``Items/{id}`` through static files (404) while
    # the ids query and the refresh endpoint work, so resolve via ``Items?Ids=``.
    payload = _emby_get("Items", {"Ids": series_id, "Fields": "Path,ProviderIds", "Limit": 1})
    items = payload.get("Items") if isinstance(payload.get("Items"), list) else []
    data = items[0] if items else {}
    path = str(data.get("Path") or "").rstrip("/")
    if not path.startswith("/media/115/"):
        raise IngestError("该剧集不在 115 STRM 媒体库中")
    providers = data.get("ProviderIds") if isinstance(data.get("ProviderIds"), dict) else {}
    return {
        "id": str(data.get("Id") or series_id),
        "name": str(data.get("Name") or ""),
        "path": path,
        "tmdb": str(providers.get("Tmdb") or ""),
    }


def season_local_path(series_id: str, season: int, show_path: str) -> str:
    data = _emby_get(f"Shows/{series_id}/Seasons", {"Fields": "Path"})
    for item in data.get("Items") or []:
        if int(item.get("IndexNumber") or 0) == int(season):
            path = str(item.get("Path") or "").rstrip("/")
            if path:
                return path
    return f"{show_path}/Season {int(season)}"


def refresh_series(series_id: str) -> None:
    try:
        with httpx.Client(timeout=60, verify=False) as client:
            client.post(
                f"{_emby_base()}/emby/Items/{series_id}/Refresh",
                params={
                    "Recursive": "true",
                    "MetadataRefreshMode": "Default",
                    "ImageRefreshMode": "Default",
                    "ReplaceAllMetadata": "false",
                    "ReplaceAllImages": "false",
                },
                headers={"X-Emby-Token": settings.emby_api_key},
            )
    except httpx.HTTPError:
        pass


def local_to_cloud(local_path: str, cloud_root: str) -> str:
    if not local_path.startswith("/media/115/"):
        raise IngestError("路径不在 /media/115 下")
    return cloud_root.rstrip("/") + local_path[len("/media/115"):]


def local_to_cms(local_path: str) -> str:
    if not local_path.startswith("/media/115/"):
        raise IngestError("路径不在 /media/115 下")
    return "/115" + local_path[len("/media/115"):]


def ensure_folder(parent_cid: str, name: str) -> str:
    name = str(name or "").strip()
    if not name:
        raise IngestError("115 目录名不能为空")
    for row in list_all(parent_cid):
        if str(row.get("n") or "") == name:
            cid = str(row.get("cid") or row.get("fid") or "")
            if cid:
                return cid
    return create_folder(parent_cid, name)


def resolve_path(parts: list[str]) -> str:
    cid = "0"
    for part in parts or []:
        cid = ensure_folder(cid, str(part))
    return cid


def move(file_id: str, parent_cid: str) -> dict:
    try:
        with _client() as client:
            response = client.post(
                "https://webapi.115.com/files/move",
                data={"pid": str(parent_cid or "0"), "fid": str(file_id)},
            )
        payload = response.json() if response.content else {}
    except httpx.HTTPError as exc:
        raise IngestError(f"115 移动失败：{exc.__class__.__name__}") from None
    if not isinstance(payload, dict):
        raise IngestError("115 移动返回格式异常")
    if payload.get("state") is False:
        raise IngestError(str(payload.get("error") or "115 移动失败"))
    return payload


def rename(file_id: str, name: str) -> dict:
    try:
        with _client() as client:
            response = client.post(
                "https://webapi.115.com/files/rename",
                data={"fid": str(file_id), "fn": str(name), "file_name": str(name)},
            )
        payload = response.json() if response.content else {}
    except httpx.HTTPError as exc:
        raise IngestError(f"115 重命名失败：{exc.__class__.__name__}") from None
    if not isinstance(payload, dict):
        raise IngestError("115 重命名返回格式异常")
    if payload.get("state") is False:
        raise IngestError(str(payload.get("error") or "115 重命名失败"))
    return payload


def cms_delete(full_y_path: str) -> int:
    try:
        with sqlite3.connect(CMS_DB, timeout=30) as conn:
            cursor = conn.execute("delete from cloud_data where full_y_path=?", (full_y_path,))
            conn.commit()
            return int(cursor.rowcount or 0)
    except sqlite3.Error:
        return 0

