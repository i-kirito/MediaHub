"""Quark drive client used by the quark115 plugin.

Only the endpoints needed for "share -> own drive -> download" are implemented.
Cookies rotate on almost every response (``__puus``), so the latest value is
kept in memory and persisted by the caller.
"""

from __future__ import annotations

import hashlib
import os
import re
import threading
import time
from typing import Any, Callable, Iterable
from urllib.parse import urlencode

import requests

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0"
)
# Quark limits oversized downloads for the browser identity (code 23018).
# Requesting the download URL as the desktop client avoids that limit.
CLIENT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) quark-cloud-drive/2.5.56 Chrome/100.0.4896.160 "
    "Electron/18.3.5.12 Safari/537.36 Channel/pckk_other_ch"
)
HOST_PC = "https://drive-pc.quark.cn"
HOST_H = "https://drive-h.quark.cn"

VIDEO_EXTS = {
    ".mkv", ".mp4", ".ts", ".m2ts", ".mts", ".avi", ".mov", ".wmv", ".flv", ".webm",
}

_SHARE_RE = re.compile(r"pan\.quark\.cn/s/([0-9a-zA-Z]+)")
_PWD_ID_RE = re.compile(r"[?&]pwd_id=([0-9a-zA-Z]+)")
_PASSCODE_RE = re.compile(
    r"(?:[?&](?:pwd|password|passcode)=|提取码\s*[:：]?\s*|访问码\s*[:：]?\s*)([0-9a-zA-Z]{4})",
    re.IGNORECASE,
)


class QuarkError(RuntimeError):
    pass


class QuarkRangeError(QuarkError):
    """The CDN ignored the Range header; fall back to a plain download."""


def parse_share_text(text: str) -> dict[str, str]:
    raw = str(text or "").strip()
    pwd_id = ""
    match = _SHARE_RE.search(raw) or _PWD_ID_RE.search(raw)
    if match:
        pwd_id = match.group(1)
    passcode = ""
    code_match = _PASSCODE_RE.search(raw)
    if code_match:
        passcode = code_match.group(1)
    return {"pwd_id": pwd_id, "passcode": passcode}


def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _error_text(payload: Any) -> str:
    data = payload if isinstance(payload, dict) else {}
    parts = [
        data.get("message"), data.get("msg"), data.get("error"), data.get("error_msg"),
    ]
    nested = data.get("data")
    if isinstance(nested, dict):
        parts.extend([nested.get("message"), nested.get("msg"), nested.get("error")])
    for part in parts:
        text = str(part or "").strip()
        if text:
            return text
    return ""


def _ok(payload: Any) -> bool:
    data = payload if isinstance(payload, dict) else {}
    code = data.get("code")
    if code is not None:
        if isinstance(code, str):
            text = code.strip().lower()
            if text in ("ok", "success", "0", ""):
                return True
            try:
                return int(text) == 0
            except ValueError:
                return False
        return _as_int(code, -1) == 0
    status = data.get("status")
    if status is not None and _as_int(status, -1) not in (0, 200):
        return False
    return True


def _parse_entry(item: dict, parent_id: str = "0") -> dict:
    name = str(item.get("file_name") or item.get("name") or "").strip()
    fid = str(item.get("fid") or item.get("file_id") or "").strip()
    if not name or not fid:
        return {}
    is_dir = bool(item.get("dir")) or _as_int(item.get("file_type"), -1) == 0
    token = str(
        item.get("share_fid_token") or item.get("fid_token") or item.get("share_token") or ""
    ).strip()
    return {
        "fid": fid,
        "fid_token": token,
        "name": name,
        "size": _as_int(item.get("size"), 0),
        "is_dir": is_dir,
        "cid": fid if is_dir else "",
        "pdir_fid": str(item.get("pdir_fid") or parent_id or "0"),
        "updated_at": str(item.get("updated_at") or item.get("last_update_at") or ""),
    }


class QuarkClient:
    def __init__(self, cookie: str, persist: Callable[[str], None] | None = None):
        self.cookie = str(cookie or "").strip()
        self.persist = persist
        self.session = requests.Session()
        self._lock = threading.Lock()

    # -- low level -----------------------------------------------------
    def _headers(self, *, client: bool = False, referer: str = "https://pan.quark.cn/") -> dict:
        headers = {
            "Cookie": self.cookie,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
            "Content-Type": "application/json",
            "Referer": referer,
            "Origin": "https://pan.quark.cn",
            "User-Agent": CLIENT_UA if client else BROWSER_UA,
        }
        return headers

    def _absorb_cookies(self, response: requests.Response) -> None:
        updates: dict[str, str] = {}
        for name in ("__puus", "__pus"):
            value = response.cookies.get(name)
            if value:
                updates[name] = value
        for header in response.raw.headers.getlist("Set-Cookie") if hasattr(response.raw, "headers") else []:
            for name in ("__puus", "__pus"):
                match = re.search(rf"(?:^|;\s*){name}=([^;]+)", header)
                if match:
                    updates[name] = match.group(1)
        if not updates:
            return
        parts = [part.strip() for part in self.cookie.split(";") if part.strip()]
        seen = set()
        merged = []
        for part in parts:
            key = part.split("=", 1)[0].strip()
            if key in updates:
                merged.append(f"{key}={updates[key]}")
                seen.add(key)
            else:
                merged.append(part)
        for key, value in updates.items():
            if key not in seen:
                merged.append(f"{key}={value}")
        self.cookie = "; ".join(merged)
        if self.persist:
            try:
                self.persist(self.cookie)
            except Exception:
                pass

    def _request(
        self,
        method: str,
        host: str,
        path: str,
        *,
        params: dict | None = None,
        body: dict | None = None,
        timeout: int = 45,
        client: bool = False,
    ) -> dict:
        query = {"pr": "ucpro", "fr": "pc", "uc_param_str": ""}
        if params:
            query.update(params)
        url = f"{host}{path}?{urlencode(query)}"
        try:
            with self._lock:
                response = self.session.request(
                    method,
                    url,
                    json=body,
                    headers=self._headers(client=client),
                    timeout=(10, max(10, timeout)),
                    allow_redirects=False,
                )
        except requests.RequestException as exc:
            raise QuarkError(f"夸克网络请求失败：{exc.__class__.__name__}") from None
        self._absorb_cookies(response)
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        if response.status_code >= 400 or not _ok(payload):
            message = _error_text(payload) or f"HTTP {response.status_code}"
            if "require login" in message.lower() or _as_int(payload.get("code"), 0) in (31001, 31002):
                raise QuarkError("夸克登录已失效，请在插件配置里更新 Cookie")
            raise QuarkError(message)
        return payload

    # -- account -------------------------------------------------------
    def profile(self) -> dict:
        try:
            payload = self._request("GET", "https://pan.quark.cn", "/account/info")
            data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
            nickname = str(data.get("nickname") or data.get("nick_name") or "")
            if nickname or data:
                return {
                    "nickname": nickname,
                    "vip": bool(data.get("vip") or data.get("member_type")),
                    "raw_type": str(data.get("member_type") or ""),
                }
        except QuarkError:
            pass
        # Fallback: a successful root listing proves the cookie is usable.
        self.list_dir("0")
        return {"nickname": "", "vip": False, "raw_type": ""}

    def list_dir(self, cid: str = "0") -> list[dict]:
        entries: list[dict] = []
        page = 1
        while page <= 20:
            payload = self._request(
                "GET", HOST_PC, "/1/clouddrive/file/sort",
                params={
                    "pdir_fid": str(cid or "0"),
                    "_page": page,
                    "_size": 200,
                    "_fetch_total": 1,
                    "_fetch_sub_dirs": 1,
                    "_sort": "file_type:asc,file_name:asc",
                    "__dt": 2093126,
                    "__t": int(time.time() * 1000),
                },
            )
            data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
            rows = data.get("list") if isinstance(data.get("list"), list) else []
            for row in rows:
                entry = _parse_entry(row if isinstance(row, dict) else {}, str(cid or "0"))
                if entry:
                    entries.append(entry)
            if not rows or not data.get("has_more"):
                break
            page += 1
        return entries

    def mkdir(self, parent: str, name: str) -> str:
        payload = self._request(
            "POST", HOST_PC, "/1/clouddrive/file",
            body={"pdir_fid": str(parent or "0"), "file_name": name, "dir_path": "", "dir_init_lock": False},
        )
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        return str(data.get("fid") or data.get("file_id") or "")

    def ensure_folder(self, parts: Iterable[str]) -> str:
        cid = "0"
        for part in parts:
            name = str(part or "").strip()
            if not name:
                continue
            existing = next(
                (item for item in self.list_dir(cid) if item["is_dir"] and item["name"] == name),
                None,
            )
            if existing:
                cid = existing["cid"]
                continue
            cid = self.mkdir(cid, name)
            if not cid:
                raise QuarkError(f"创建夸克目录失败：{name}")
        return cid

    # -- share ---------------------------------------------------------
    def share_token(self, pwd_id: str, passcode: str = "") -> str:
        payload = self._request(
            "POST", HOST_H, "/1/clouddrive/share/sharepage/token",
            params={"__dt": 994, "__t": int(time.time() * 1000)},
            body={"pwd_id": pwd_id, "passcode": passcode or ""},
        )
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        token = str(data.get("stoken") or data.get("token") or "").strip()
        if not token:
            raise QuarkError("夸克分享令牌获取失败")
        return token

    def share_entries(
        self,
        pwd_id: str,
        stoken: str,
        *,
        cid: str = "0",
        recursive: bool = True,
        max_entries: int = 3000,
    ) -> list[dict]:
        entries: list[dict] = []
        queue = [str(cid or "0")]
        visited = set()
        while queue and len(entries) < max_entries:
            folder = queue.pop(0)
            if folder in visited:
                continue
            visited.add(folder)
            page = 1
            while page <= 20 and len(entries) < max_entries:
                payload = self._request(
                    "GET", HOST_H, "/1/clouddrive/share/sharepage/detail",
                    params={
                        "pwd_id": pwd_id,
                        "stoken": stoken,
                        "pdir_fid": folder,
                        "force": 0,
                        "_page": page,
                        "_size": 200,
                        "_fetch_banner": 1,
                        "_fetch_share": 1,
                        "_fetch_total": 1,
                        "_sort": "file_type:asc,file_name:asc",
                        "__dt": 1589,
                        "__t": int(time.time() * 1000),
                    },
                )
                data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
                rows = data.get("list") if isinstance(data.get("list"), list) else []
                for row in rows:
                    entry = _parse_entry(row if isinstance(row, dict) else {}, folder)
                    if not entry:
                        continue
                    entry["parent_cid"] = folder
                    entries.append(entry)
                    if recursive and entry["is_dir"]:
                        queue.append(entry["cid"])
                    if len(entries) >= max_entries:
                        break
                if not rows or not data.get("has_more"):
                    break
                page += 1
        return entries

    def share_title(self, pwd_id: str, stoken: str) -> str:
        payload = self._request(
            "GET", HOST_H, "/1/clouddrive/share/sharepage/detail",
            params={
                "pwd_id": pwd_id, "stoken": stoken, "pdir_fid": "0",
                "force": 0, "_page": 1, "_size": 1, "_fetch_share": 1,
                "__dt": 1589, "__t": int(time.time() * 1000),
            },
        )
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        share = data.get("share") if isinstance(data.get("share"), dict) else {}
        return str(share.get("title") or share.get("share_name") or "").strip()

    def save_share(
        self,
        pwd_id: str,
        stoken: str,
        fids: list[str],
        tokens: list[str],
        to_cid: str,
    ) -> str:
        body = {
            "pwd_id": pwd_id,
            "stoken": stoken,
            "pdir_fid": "0",
            "to_pdir_fid": str(to_cid or "0"),
            "fid_list": fids,
            "fid_token_list": tokens,
            "scene": "link",
        }
        last_error = ""
        for host in (HOST_H, HOST_PC):
            try:
                payload = self._request("POST", host, "/1/clouddrive/share/sharepage/save", body=body)
            except QuarkError as exc:
                last_error = str(exc)
                continue
            data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
            task_id = str(data.get("task_id") or "").strip()
            nested = data.get("task_resp") if isinstance(data.get("task_resp"), dict) else {}
            if not task_id:
                task_id = str(nested.get("task_id") or "").strip()
            return task_id
        if "自己的分享" in last_error:
            raise QuarkError("夸克不允许转存本账号创建的分享，请使用他人分享链接")
        raise QuarkError(last_error or "夸克转存失败")

    def wait_task(self, task_id: str, timeout: float = 180.0) -> None:
        if not task_id:
            return
        deadline = time.monotonic() + max(10.0, timeout)
        while time.monotonic() < deadline:
            payload = self._request(
                "GET", HOST_PC, "/1/clouddrive/task",
                params={"task_id": task_id, "__t": int(time.time() * 1000)},
            )
            data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
            status = _as_int(data.get("status"), 0)
            if status == 2:
                return
            if status == 3:
                raise QuarkError(str(data.get("message") or "夸克转存任务失败"))
            time.sleep(1.2)
        raise QuarkError("等待夸克转存任务超时")

    # -- download ------------------------------------------------------
    def download_url(self, fid: str) -> str:
        payload = self._request(
            "POST", HOST_PC, "/1/clouddrive/file/download",
            body={"fids": [str(fid)]}, client=True,
        )
        rows = payload.get("data") if isinstance(payload.get("data"), list) else []
        first = rows[0] if rows and isinstance(rows[0], dict) else {}
        url = str(first.get("download_url") or "").strip()
        if not url:
            raise QuarkError("夸克下载直链获取失败")
        return url

    def delete_files(self, parent_cid: str, entries: list[dict]) -> None:
        if not entries:
            return
        body = {
            "action_type": 2,
            "file_list": [
                {"fid": entry["fid"], "file_name": entry["name"], "pdir_fid": parent_cid}
                for entry in entries
            ],
            "pdir_fid": parent_cid,
        }
        self._request("POST", HOST_PC, "/1/clouddrive/file/delete", body=body)


def _retry_url(callback: Callable[[], tuple[str, str]], state: dict, lock: threading.Lock) -> None:
    url, cookie = callback()
    with lock:
        state["url"] = url
        state["cookie"] = cookie


def download_segmented(
    url: str,
    cookie: str,
    dest: str,
    size: int,
    *,
    segment_mb: int = 16,
    workers: int = 3,
    progress: Callable[[int], None] | None = None,
    cancel: threading.Event | None = None,
    refresh: Callable[[], tuple[str, str]] | None = None,
) -> tuple[str, str]:
    """Download a Quark file with Range segments.

    Returns ``(sha1, md5)``. Quark throttles whole-file streaming for free
    accounts, but serves Range requests at normal speed.
    """
    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    if size <= 0:
        raise QuarkError("文件大小未知，无法分段下载")

    segment = max(1, min(128, int(segment_mb or 16))) * 1024 * 1024
    ranges = [(offset, min(offset + segment, size) - 1) for offset in range(0, size, segment)]
    state = {"url": url, "cookie": cookie}
    lock = threading.Lock()
    done = {"bytes": 0}
    abort = threading.Event()

    def base_headers(current_cookie: str) -> dict:
        return {
            "Cookie": current_cookie,
            "Referer": "https://pan.quark.cn/",
            "User-Agent": CLIENT_UA,
            "Accept": "*/*",
        }

    def fetch_range(start: int, end: int) -> None:
        attempts = 0
        while True:
            if cancel and cancel.is_set():
                raise QuarkError("任务已取消")
            if abort.is_set():
                raise QuarkError("下载已中止")
            with lock:
                current_url = state["url"]
                current_cookie = state["cookie"]
            headers = base_headers(current_cookie)
            headers["Range"] = f"bytes={start}-{end}"
            try:
                response = requests.get(
                    current_url, headers=headers, stream=True,
                    timeout=(10, 120), allow_redirects=True,
                )
            except requests.RequestException as exc:
                attempts += 1
                if attempts > 3:
                    raise QuarkError(f"夸克下载网络错误：{exc.__class__.__name__}") from None
                if refresh:
                    try:
                        _retry_url(refresh, state, lock)
                    except Exception:
                        pass
                time.sleep(1.5 * attempts)
                continue
            status = response.status_code
            if status == 206:
                with open(dest, "r+b") as handle:
                    handle.seek(start)
                    for chunk in response.iter_content(1024 * 256):
                        if not chunk:
                            continue
                        if cancel and cancel.is_set():
                            response.close()
                            raise QuarkError("任务已取消")
                        handle.write(chunk)
                        with lock:
                            done["bytes"] += len(chunk)
                            if progress:
                                progress(done["bytes"])
                response.close()
                return
            response.close()
            if status == 200:
                raise QuarkRangeError("服务器未按 Range 返回")
            if (status in (401, 403, 429) or status >= 500) and attempts < 3:
                attempts += 1
                if refresh:
                    try:
                        _retry_url(refresh, state, lock)
                    except Exception:
                        pass
                time.sleep(1.5 * attempts)
                continue
            raise QuarkError(f"夸克下载失败：HTTP {status}")

    with open(dest, "wb") as handle:
        handle.truncate(size)

    errors: list[BaseException] = []
    from concurrent.futures import ThreadPoolExecutor

    def guarded(start: int, end: int) -> None:
        try:
            fetch_range(start, end)
        except BaseException as exc:  # noqa: BLE001 - propagated to caller
            errors.append(exc)
            abort.set()

    with ThreadPoolExecutor(max_workers=max(1, min(8, int(workers or 3)))) as pool:
        for start, end in ranges:
            pool.submit(guarded, start, end)
    if errors:
        raise errors[0]
    if cancel and cancel.is_set():
        raise QuarkError("任务已取消")
    return sha1_md5(dest)


def sha1_md5(path: str) -> tuple[str, str]:
    sha1 = hashlib.sha1()
    md5 = hashlib.md5()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            sha1.update(chunk)
            md5.update(chunk)
    return sha1.hexdigest().upper(), md5.hexdigest().upper()


def download_plain(
    url: str,
    cookie: str,
    dest: str,
    *,
    progress: Callable[[int], None] | None = None,
    cancel: threading.Event | None = None,
) -> tuple[str, str]:
    """Fallback for CDNs that ignore Range requests."""
    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    headers = {
        "Cookie": cookie,
        "Referer": "https://pan.quark.cn/",
        "User-Agent": CLIENT_UA,
        "Accept": "*/*",
    }
    written = 0
    try:
        with requests.get(url, headers=headers, stream=True, timeout=(10, 300)) as response:
            response.raise_for_status()
            with open(dest, "wb") as handle:
                for chunk in response.iter_content(1024 * 512):
                    if not chunk:
                        continue
                    if cancel and cancel.is_set():
                        raise QuarkError("任务已取消")
                    handle.write(chunk)
                    written += len(chunk)
                    if progress:
                        progress(written)
    except requests.RequestException as exc:
        raise QuarkError(f"夸克下载失败：{exc.__class__.__name__}") from None
    return sha1_md5(dest)

