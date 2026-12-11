"""MediaHub plugin: Quark share -> 115 cloud -> CMS/STRM -> Emby refresh."""

from __future__ import annotations

import io
import json
import os
import re
import shutil
import sqlite3
import threading
import time
from pathlib import Path
from urllib.parse import urlencode

import qrcode
import requests
from fastapi import Depends, HTTPException, Request
from fastapi.responses import Response

from app.core.deps import CurrentUser, require_admin
from app.plugins.base import PluginBase

from . import ingest
from .quark import (
    QuarkClient,
    QuarkError,
    QuarkRangeError,
    VIDEO_EXTS,
    download_plain,
    download_segmented,
    parse_share_text,
)
from .store import JobStore

DATA = Path("/workspace/data/plugin-data/quark115")
GAP_DB = "/workspace/data/refiner/refiner.db"


def _as_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _human_size(value) -> str:
    size = float(value or 0)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f}{unit}" if unit != "B" else f"{int(size)}B"
        size /= 1024
    return f"{size:.1f}TB"


def _truthy(value) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in ("1", "true", "on", "yes")


class Quark115Plugin(PluginBase):
    id = "quark115"
    name = "夸克转 115"
    description = "夸克分享解析、分段下载、写入 115、CMS/STRM 入库并刷新 Emby"
    icon = "fa-right-left"
    icon_color = "from-blue-500 to-cyan-500"
    version = "1.0.1"
    author = "MediaHub"
    panel_enabled = True
    panel_button_text = "跨盘入库"
    panel_button_icon = "fa-cloud-arrow-down"
    panel_button_color = "text-sky-500"
    panel_has_style = False

    def __init__(self):
        super().__init__()
        self.store = JobStore(str(DATA / "jobs.db"))
        (DATA / "staging").mkdir(parents=True, exist_ok=True)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._run_lock = threading.Lock()
        self._last_persist = 0.0
        self._current_job = ""
        self._qr: dict[str, dict] = {}
        self._qr_lock = threading.Lock()
        self._routes()

    # -- configuration -------------------------------------------------
    def get_config_schema(self):
        return [
            {
                "key": "quark_cookie",
                "label": "夸克 Cookie",
                "type": "password",
                "placeholder": "__pus=...; __puus=...",
                "hint": "浏览器登录 pan.quark.cn 后复制完整 Cookie；留空表示保留原值",
            },
            {
                "key": "cloud_root",
                "label": "115 挂载根目录",
                "type": "text",
                "placeholder": "/cloud115",
                "hint": "容器内 CloudDrive2 115 挂载点，对应 /115open/115",
            },
            {
                "key": "staging_dir",
                "label": "本地暂存目录",
                "type": "text",
                "placeholder": "/workspace/data/plugin-data/quark115/staging",
            },
            {"key": "segment_mb", "label": "分段大小 (MB)", "type": "number", "placeholder": "16"},
            {"key": "parallel", "label": "分段并发数", "type": "number", "placeholder": "3"},
            {
                "key": "upload_timeout_min",
                "label": "115 上传等待上限 (分钟)",
                "type": "number",
                "placeholder": "40",
            },
            {
                "key": "cleanup_quark",
                "label": "成功后清理夸克中转文件",
                "type": "toggle",
            },
        ]

    def settings(self) -> dict:
        raw = self._get_config() or {}
        return {
            "cloud_root": str(raw.get("cloud_root") or "/cloud115").rstrip("/"),
            "staging_dir": str(raw.get("staging_dir") or (DATA / "staging")),
            "segment_mb": max(1, min(128, _as_int(raw.get("segment_mb"), 16) or 16)),
            "parallel": max(1, min(8, _as_int(raw.get("parallel"), 3) or 3)),
            "upload_timeout_min": max(5, min(240, _as_int(raw.get("upload_timeout_min"), 40) or 40)),
            "cleanup_quark": _truthy(raw.get("cleanup_quark")),
        }

    def _cookie(self) -> str:
        raw = (self._get_config() or {}).get("quark_cookie") or ""
        if not raw:
            return ""
        try:
            return str(self.decrypt_field(raw) or "").strip()
        except Exception:
            return ""

    def _encrypt_config_fields(self, raw: dict) -> dict:
        if not isinstance(raw, dict):
            raise HTTPException(422, "配置格式无效")
        old = self._get_config() or {}
        clean = dict(raw)
        cookie = str(raw.get("quark_cookie") or "").strip()
        if cookie and cookie != old.get("quark_cookie"):
            if len(cookie) < 20 or "__pu" not in cookie:
                raise HTTPException(422, "夸克 Cookie 格式不正确")
            clean["quark_cookie"] = self.encrypt_field(cookie)
        elif old.get("quark_cookie"):
            clean["quark_cookie"] = old["quark_cookie"]
        cloud_root = str(raw.get("cloud_root") or "/cloud115").strip()
        if not cloud_root.startswith("/"):
            raise HTTPException(422, "115 挂载根目录必须是容器内绝对路径")
        clean["cloud_root"] = cloud_root.rstrip("/") or "/"
        clean["segment_mb"] = str(max(1, min(128, _as_int(raw.get("segment_mb"), 16) or 16)))
        clean["parallel"] = str(max(1, min(8, _as_int(raw.get("parallel"), 3) or 3)))
        clean["upload_timeout_min"] = str(
            max(5, min(240, _as_int(raw.get("upload_timeout_min"), 40) or 40))
        )
        clean["cleanup_quark"] = _truthy(raw.get("cleanup_quark"))
        return clean

    def _persist_cookie(self, cookie: str) -> None:
        now = time.time()
        if now - self._last_persist < 60:
            return
        self._last_persist = now
        try:
            from app.plugins import update_plugin_config

            update_plugin_config(self.id, {"quark_cookie": self.encrypt_field(cookie)})
        except Exception:
            pass

    # -- QR login ------------------------------------------------------
    QR_SCAN_PAGE = "https://su.quark.cn/4_eMHBJ"
    QR_UA = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )

    def _qr_start(self) -> dict:
        session = requests.Session()
        try:
            response = session.post(
                "https://uop.quark.cn/cas/ajax/getTokenForQrcodeLogin",
                params={"client_id": "532", "v": "1.2"},
                headers={"User-Agent": self.QR_UA},
                timeout=15,
            )
            payload = response.json()
        except (requests.RequestException, ValueError):
            raise HTTPException(502, "获取夸克登录二维码失败") from None
        members = ((payload.get("data") or {}).get("members") or {}) if isinstance(payload, dict) else {}
        token = str(members.get("token") or "")
        if not token:
            raise HTTPException(502, str(payload.get("message") or "获取夸克登录二维码失败"))
        scan_url = self.QR_SCAN_PAGE + "?" + urlencode({
            "token": token,
            "client_id": "532",
            "ssb": "weblogin",
            "uc_param_str": "",
            "uc_biz_str": "S:custom|OPT:SAREA@0|OPT:IMMERSIVE@1|OPT:BACK_BTN_STYLE@0",
        })
        now = time.time()
        with self._qr_lock:
            for key, entry in list(self._qr.items()):
                if now - entry["created"] > 600:
                    self._qr.pop(key, None)
            self._qr[token] = {"session": session, "url": scan_url, "created": now}
        return {
            "token": token,
            "scan_url": scan_url,
            "image": f"/api/plugins/quark115/qr/{token}/image",
            "expires_in": 300,
        }

    def _qr_exchange(self, session: requests.Session, ticket: str) -> str:
        headers = {"User-Agent": self.QR_UA, "Referer": "https://pan.quark.cn/"}
        try:
            response = session.get(
                "https://pan.quark.cn/account/info",
                params={"st": ticket, "lw": "scan"},
                headers=headers, timeout=20, allow_redirects=True,
            )
            jar = session.cookies.get_dict()
            if not any(key in jar for key in ("__pus", "__puus")):
                session.get(
                    "https://pan.quark.cn/account/info",
                    params={"st": ticket, "fr": "pc", "platform": "pc"},
                    headers=headers, timeout=20, allow_redirects=True,
                )
                jar = session.cookies.get_dict()
            if not any(key in jar for key in ("__pus", "__puus")):
                session.get(
                    "https://uop.quark.cn/cas/login",
                    params={"service": "https://pan.quark.cn/", "st": ticket},
                    headers=headers, timeout=20, allow_redirects=True,
                )
                jar = session.cookies.get_dict()
            if "__puus" not in jar:
                session.get(
                    "https://drive-pc.quark.cn/1/clouddrive/config",
                    params={"pr": "ucpro", "fr": "pc", "uc_param_str": ""},
                    headers=headers, timeout=20,
                )
                jar = session.cookies.get_dict()
            if not any(key in jar for key in ("__pus", "__puus")):
                try:
                    payload = response.json()
                except ValueError:
                    payload = {}
                if isinstance(payload, dict) and payload.get("success") is False:
                    raise HTTPException(502, str(payload.get("msg") or "夸克登录票据兑换失败"))
        except requests.RequestException:
            raise HTTPException(502, "夸克登录票据兑换失败") from None
        if not jar:
            raise HTTPException(502, "夸克未返回登录 Cookie")
        cookie = "; ".join(f"{key}={value}" for key, value in jar.items())
        try:
            profile = QuarkClient(cookie).profile()
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(409, f"夸克登录态校验失败：{exc}") from None
        raw = dict(self._get_config() or {})
        raw["quark_cookie"] = cookie
        clean = self._encrypt_config_fields(raw)
        from app.plugins import save_plugin_config

        save_plugin_config(self.id, clean)
        self.log(f"夸克扫码登录成功：{profile.get('nickname') or '已登录'}", notify=False)
        return str(profile.get("nickname") or "")

    # -- lifecycle -----------------------------------------------------
    def on_enable(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name="quark115-worker", daemon=True)
        self._thread.start()

    def on_disable(self):
        self._stop.set()

    def _loop(self):
        while not self._stop.wait(2):
            if not self.enabled:
                continue
            job = self.store.next_queued()
            if not job:
                continue
            with self._run_lock:
                try:
                    self._run_job(job)
                except Exception as exc:  # noqa: BLE001
                    self.log(f"任务 {job['id'][:8]} 失败：{exc}", notify=False)
                    self.store.update_job(job["id"], status="failed", error=str(exc)[:500])
                finally:
                    self._current_job = ""

    # -- job execution -------------------------------------------------
    @staticmethod
    def _job_payload(job: dict) -> dict:
        try:
            payload = json.loads(str(job.get("payload") or "{}"))
        except (TypeError, ValueError):
            payload = {}
        return payload if isinstance(payload, dict) else {}

    @staticmethod
    def _rel_115_parts(local_dir: str) -> list[str]:
        prefix = "/media/115/"
        text = str(local_dir or "")
        if not text.startswith(prefix):
            raise RuntimeError("目录不在 115 挂载内：" + text)
        return ["115", *[part for part in text[len(prefix):].split("/") if part]]

    def _run_job(self, job: dict) -> None:
        job_id = job["id"]
        self._current_job = job_id
        payload = self._job_payload(job)
        kind = str(payload.get("kind") or "tv")
        cfg = self.settings()
        cookie = self._cookie()
        if not cookie:
            raise RuntimeError("夸克 Cookie 未配置")
        if not os.path.isdir(cfg["cloud_root"]):
            raise RuntimeError(f"115 挂载目录不存在：{cfg['cloud_root']}")

        if kind == "movie":
            series = {
                "id": str(payload.get("emby_item_id") or ""),
                "name": str(payload.get("title") or job["series_name"] or ""),
                "path": str(payload.get("local_dir") or ""),
                "tmdb": str(payload.get("tmdb_id") or ""),
            }
        else:
            series = ingest.series_info(job["series_id"])
        self.store.update_job(job_id, status="running", error="", series_name=series["name"])
        self.log(f"任务 {job_id[:8]} 开始：{series['name']} / {job['total']} 个文件", notify=False)

        client = QuarkClient(cookie, persist=self._persist_cookie)
        share = parse_share_text(job["share_url"])
        if not share.get("pwd_id"):
            raise RuntimeError("夸克分享链接无效")
        passcode = job.get("passcode") or share.get("passcode") or ""
        stoken = client.share_token(share["pwd_id"], passcode)
        entries = client.share_entries(share["pwd_id"], stoken, recursive=True)
        token_map = {entry["fid"]: entry.get("fid_token", "") for entry in entries}

        items = self.store.pending_items(job_id)
        for item in items:
            token = token_map.get(item["fid"], "")
            if token and token != item.get("fid_token"):
                self.store.update_item(job_id, item["idx"], fid_token=token)
                item["fid_token"] = token

        folder = client.ensure_folder(["云下载", "跨盘中转", f"quark115-{job_id[:8]}"])
        self.store.update_job(job_id, error="")

        any_done = False
        if kind == "movie":
            try:
                self._process_movie_item(
                    job, payload, series, cfg, client,
                    self.store.pending_items(job_id)[0],
                    share["pwd_id"], stoken, folder,
                )
                any_done = True
            except Exception as exc:  # noqa: BLE001
                self.log(f"任务 {job_id[:8]} 电影处理失败：{exc}", notify=False)
                item = self.store.pending_items(job_id)[0]
                self.store.update_item(
                    job_id, item["idx"], status="failed", stage="", error=str(exc)[:400]
                )
        else:
            for item in self.store.pending_items(job_id):
                if self.store.cancel_requested(job_id):
                    self.store.update_item(job_id, item["idx"], status="canceled", stage="")
                    continue
                if item["status"] == "done":
                    continue
                try:
                    self._process_item(
                        job, series, cfg, client, item,
                        share["pwd_id"], stoken, folder,
                    )
                    any_done = True
                except Exception as exc:  # noqa: BLE001
                    self.log(f"任务 {job_id[:8]} 第 {item['idx'] + 1} 项失败：{exc}", notify=False)
                    self.store.update_item(
                        job_id, item["idx"], status="failed", stage="", error=str(exc)[:400]
                    )

        if any_done:
            if kind == "tv_wash":
                self._finalize_tv_wash(job, payload, series)
            if series["id"]:
                ingest.refresh_series(series["id"])

        done, failed = self.store.counts(job_id)
        canceled = self.store.cancel_requested(job_id)
        status = "canceled" if canceled and done == 0 else ("partial" if failed else "done")
        if canceled and done:
            status = "partial"
        self.store.update_job(job_id, status=status, done=done, failed=failed)
        self.log(f"任务 {job_id[:8]} 结束：成功 {done} / 失败 {failed} / 状态 {status}", notify=False)
        if payload.get("review_id") or payload.get("gap"):
            try:
                from overlay import gap_quark_import

                gap_quark_import.finalize_review_job(self.store.get(job_id) or job, status, done, failed)
            except Exception as exc:  # noqa: BLE001
                self.log(f"任务 {job_id[:8]} 回填审核状态失败：{exc}", notify=False)

    def _process_item(self, job, series, cfg, client, item, pwd_id, stoken, folder) -> None:
        job_id = job["id"]
        idx = item["idx"]
        self.store.update_item(job_id, idx, status="running", stage="转存到夸克", error="")

        def find_saved():
            return next(
                (entry for entry in client.list_dir(folder)
                 if entry["name"] == item["src_name"]
                 and int(entry["size"] or 0) == int(item["size"] or 0)),
                None,
            )

        saved = find_saved()
        if not saved:
            task_id = client.save_share(
                pwd_id, stoken, [item["fid"]], [item.get("fid_token") or ""], folder
            )
            if task_id:
                client.wait_task(task_id, timeout=180)
            else:
                time.sleep(2)
            for _ in range(10):
                saved = find_saved()
                if saved:
                    break
                time.sleep(2)
        if not saved:
            raise RuntimeError("夸克中转目录中未找到该文件")
        fid = saved["fid"]

        season_path = ingest.season_local_path(series["id"], item["season"], series["path"])
        cms_season_path = ingest.local_to_cms(season_path)
        season_dir = ingest.cms_lookup(cms_season_path)
        if not season_dir:
            show_cid_row = ingest.cms_lookup(ingest.local_to_cms(series["path"]))
            if not show_cid_row:
                raise RuntimeError("CMS 中找不到剧集目录")
            folder_name = os.path.basename(season_path)
            cid = ingest.create_folder(show_cid_row["fid"], folder_name)
            if not cid:
                raise RuntimeError("创建 Season 目录失败")
            season_dir = {"fid": cid}
        season_cid = season_dir["fid"]

        dst = item.get("dst") or ingest.build_dst(
            series["name"], item["season"], item["episode"], item["src_name"]
        )
        self.store.update_item(job_id, idx, dst=dst)

        cloud_dir = ingest.local_to_cloud(season_path, cfg["cloud_root"])
        for attempt in range(12):
            try:
                os.makedirs(cloud_dir, exist_ok=True)
                break
            except OSError:
                if attempt == 11:
                    raise
                time.sleep(3)
        cloud_file = os.path.join(cloud_dir, dst)

        existing = next(
            (row for row in ingest.list_all(season_cid)
             if str(row.get("n") or "") == dst and int(row.get("s") or 0) == int(item["size"] or 0)),
            None,
        )
        if existing:
            self.store.update_item(job_id, idx, stage="115 已存在", bytes_done=int(item["size"] or 0))
            self._finish_cms(series, item, dst, season_cid, season_path, existing)
            self.store.update_item(job_id, idx, status="done", stage="完成")
            return

        staging = Path(cfg["staging_dir"]) / job_id
        staging.mkdir(parents=True, exist_ok=True)
        safe_name = re.sub(r'[\\/:*?"<>|]', "_", str(item["src_name"]))
        local_file = staging / f"{idx:03d}_{safe_name}"
        if local_file.exists():
            local_file.unlink()

        free = shutil.disk_usage(str(staging)).free
        if free < int(item["size"] or 0) * 1.2 + 2 * 1024 ** 3:
            raise RuntimeError("暂存盘空间不足")

        cancel = threading.Event()
        last = {"t": 0.0}

        def progress(value: int) -> None:
            now = time.time()
            if now - last["t"] < 1.0:
                return
            last["t"] = now
            if self.store.cancel_requested(job_id):
                cancel.set()
            self.store.update_item(job_id, idx, bytes_done=int(value))

        self.store.update_item(job_id, idx, stage="下载中", bytes_done=0)
        url = client.download_url(fid)

        def refresh_url():
            return client.download_url(fid), client.cookie

        try:
            sha1, md5 = download_segmented(
                url, client.cookie, str(local_file), int(item["size"]),
                segment_mb=cfg["segment_mb"], workers=cfg["parallel"],
                progress=progress, cancel=cancel, refresh=refresh_url,
            )
        except QuarkRangeError:
            sha1, md5 = download_plain(
                url, client.cookie, str(local_file), progress=progress, cancel=cancel
            )
        if cancel.is_set():
            raise RuntimeError("任务已取消")
        actual = local_file.stat().st_size
        if actual != int(item["size"]):
            raise RuntimeError(f"下载大小不一致：{actual} != {item['size']}")

        self.store.update_item(job_id, idx, stage="写入 115", bytes_done=0)
        copied = {"bytes": 0}

        def copy_progress(value: int) -> None:
            now = time.time()
            if now - last["t"] < 1.0:
                return
            last["t"] = now
            if self.store.cancel_requested(job_id):
                cancel.set()
            self.store.update_item(job_id, idx, bytes_done=int(value))

        try:
            with open(local_file, "rb") as source, open(cloud_file, "wb") as target:
                while True:
                    if cancel.is_set():
                        raise RuntimeError("任务已取消")
                    chunk = source.read(4 * 1024 * 1024)
                    if not chunk:
                        break
                    target.write(chunk)
                    copied["bytes"] += len(chunk)
                    copy_progress(copied["bytes"])
                target.flush()
                try:
                    os.fsync(target.fileno())
                except OSError:
                    pass
        except Exception:
            try:
                os.unlink(cloud_file)
            except OSError:
                pass
            raise

        self.store.update_item(job_id, idx, stage="等待 115 完成")
        row = ingest.wait_file(
            season_cid, dst, int(item["size"]),
            timeout=cfg["upload_timeout_min"] * 60.0,
            cancel=lambda: self.store.cancel_requested(job_id),
        )
        self._finish_cms(series, item, dst, season_cid, season_path, row)
        self._dedupe_same_name(season_cid, dst, int(item["size"] or 0), str(row.get("fid") or ""),
                               os.path.basename(str(series.get("path") or "tv")))
        try:
            local_file.unlink()
        except OSError:
            pass
        if cfg.get("cleanup_quark"):
            try:
                client.delete_files(folder, [saved])
            except Exception as exc:  # noqa: BLE001
                self.log(f"清理夸克中转失败：{exc}", notify=False)
        self.store.update_item(
            job_id, idx, status="done", stage="完成", bytes_done=int(item["size"] or 0),
            fid115=str(row.get("fid") or ""), pick_code=str(row.get("pc") or ""),
        )

    def _finish_cms(self, series, item, dst, season_cid, season_path, row) -> None:
        pick_code = str(row.get("pc") or "")
        if not pick_code:
            raise RuntimeError("115 未返回 pick_code")
        now = int(time.time())
        ext = os.path.splitext(dst)[1].lstrip(".").lower()
        cms_dir = ingest.local_to_cms(season_path)
        record = {
            "fid": str(row.get("fid") or ""),
            "name": dst,
            "f_modify_time": int(row.get("te") or now),
            "pid": season_cid,
            "p_name": os.path.basename(season_path),
            "full_y_path": f"{cms_dir}/{dst}",
            "pick_code": pick_code,
            "sha1": str(row.get("sha") or ""),
            "size": int(row.get("s") or item["size"] or 0),
            "is_dir": 0,
            "is_media_dir": 0,
            "suffix": ext,
            "thumb": "",
            "local_name": os.path.splitext(dst)[0] + ".strm",
            "local_path": season_path,
            "action": "STRM",
            "status": 1,
            "sync_time": now,
            "desc": "夸克跨盘入库",
            "create_time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "last_update_time": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        ingest.cms_upsert(record)
        ingest.write_strm(season_path, dst, pick_code)

    def _process_movie_item(self, job, payload, series, cfg, client, item,
                            pwd_id, stoken, folder) -> None:
        job_id = job["id"]
        idx = item["idx"]
        self.store.update_item(job_id, idx, status="running", stage="转存到夸克", error="")

        def find_saved():
            return next(
                (entry for entry in client.list_dir(folder)
                 if entry["name"] == item["src_name"]
                 and int(entry["size"] or 0) == int(item["size"] or 0)),
                None,
            )

        saved = find_saved()
        if not saved:
            task_id = client.save_share(
                pwd_id, stoken, [item["fid"]], [item.get("fid_token") or ""], folder
            )
            if task_id:
                client.wait_task(task_id, timeout=180)
            else:
                time.sleep(2)
            for _ in range(10):
                saved = find_saved()
                if saved:
                    break
                time.sleep(2)
        if not saved:
            raise RuntimeError("夸克中转目录中未找到该文件")

        staging = Path(cfg["staging_dir"]) / job_id
        staging.mkdir(parents=True, exist_ok=True)
        safe_name = re.sub(r'[\\/:*?"<>|]', "_", str(item["src_name"]))
        local_file = staging / f"{idx:03d}_{safe_name}"
        if local_file.exists():
            local_file.unlink()
        free = shutil.disk_usage(str(staging)).free
        if free < int(item["size"] or 0) * 1.2 + 2 * 1024 ** 3:
            raise RuntimeError("暂存盘空间不足")

        cancel = threading.Event()
        last = {"t": 0.0}

        def progress(value: int) -> None:
            now = time.time()
            if now - last["t"] < 1.0:
                return
            last["t"] = now
            if self.store.cancel_requested(job_id):
                cancel.set()
            self.store.update_item(job_id, idx, bytes_done=int(value))

        self.store.update_item(job_id, idx, stage="下载中", bytes_done=0)
        url = client.download_url(saved["fid"])

        def refresh_url():
            return client.download_url(saved["fid"]), client.cookie

        try:
            sha1, md5 = download_segmented(
                url, client.cookie, str(local_file), int(item["size"]),
                segment_mb=cfg["segment_mb"], workers=cfg["parallel"],
                progress=progress, cancel=cancel, refresh=refresh_url,
            )
        except QuarkRangeError:
            sha1, md5 = download_plain(
                url, client.cookie, str(local_file), progress=progress, cancel=cancel
            )
        if cancel.is_set():
            raise RuntimeError("任务已取消")
        actual = local_file.stat().st_size
        if actual != int(item["size"]):
            raise RuntimeError(f"下载大小不一致：{actual} != {item['size']}")

        local_dir = str(payload.get("local_dir") or "").rstrip("/")
        if not local_dir.startswith("/media/115/"):
            raise RuntimeError("电影目录不在 115 STRM 媒体库中")
        cid = ingest.resolve_path(self._rel_115_parts(local_dir))
        cloud_dir = ingest.local_to_cloud(local_dir, cfg["cloud_root"])
        for attempt in range(12):
            try:
                os.makedirs(cloud_dir, exist_ok=True)
                break
            except OSError:
                if attempt == 11:
                    raise
                time.sleep(3)
        dst = str(item.get("dst") or item["src_name"])
        cloud_file = os.path.join(cloud_dir, dst)

        existing = next(
            (row for row in ingest.list_all(cid)
             if str(row.get("n") or "") == dst and int(row.get("s") or 0) == int(item["size"] or 0)),
            None,
        )
        if existing:
            self.store.update_item(job_id, idx, stage="115 已存在", bytes_done=int(item["size"] or 0))
            self._finish_movie_cms(payload, existing, dst, cid)
            self.store.update_item(job_id, idx, status="done", stage="完成")
            return

        self.store.update_item(job_id, idx, stage="写入 115", bytes_done=0)
        copied = {"bytes": 0}

        def copy_progress(value: int) -> None:
            now = time.time()
            if now - last["t"] < 1.0:
                return
            last["t"] = now
            if self.store.cancel_requested(job_id):
                cancel.set()
            self.store.update_item(job_id, idx, bytes_done=int(value))

        try:
            with open(local_file, "rb") as source, open(cloud_file, "wb") as target:
                while True:
                    if cancel.is_set():
                        raise RuntimeError("任务已取消")
                    chunk = source.read(4 * 1024 * 1024)
                    if not chunk:
                        break
                    target.write(chunk)
                    copied["bytes"] += len(chunk)
                    copy_progress(copied["bytes"])
                target.flush()
                try:
                    os.fsync(target.fileno())
                except OSError:
                    pass
        except Exception:
            try:
                os.unlink(cloud_file)
            except OSError:
                pass
            raise

        self.store.update_item(job_id, idx, stage="等待 115 完成")
        row = ingest.wait_file(
            cid, dst, int(item["size"]),
            timeout=cfg["upload_timeout_min"] * 60.0,
            cancel=lambda: self.store.cancel_requested(job_id),
        )
        self._finish_movie_cms(payload, row, dst, cid)
        self._dedupe_same_name(cid, dst, int(item["size"] or 0), str(row.get("fid") or ""),
                               str(payload.get("folder_name") or "movie"))
        if str(payload.get("mode") or "") == "wash":
            try:
                self._wash_movie_files(payload, cid, dst)
            except Exception as exc:  # noqa: BLE001
                self.log(f"任务 {job_id[:8]} 旧电影版本搬移失败：{exc}", notify=False)
        try:
            local_file.unlink()
        except OSError:
            pass
        if cfg.get("cleanup_quark"):
            try:
                client.delete_files(folder, [saved])
            except Exception as exc:  # noqa: BLE001
                self.log(f"清理夸克中转失败：{exc}", notify=False)
        self.store.update_item(
            job_id, idx, status="done", stage="完成", bytes_done=int(item["size"] or 0),
            fid115=str(row.get("fid") or ""), pick_code=str(row.get("pc") or ""),
        )

    def _dedupe_same_name(self, folder_cid: str, name: str, size: int, keep_fid: str,
                          folder_label: str) -> None:
        """CloudDrive occasionally uploads the same file twice; keep the CMS one."""
        try:
            duplicates = [
                row for row in ingest.list_all(folder_cid)
                if str(row.get("n") or "") == name
                and int(row.get("s") or 0) == int(size or 0)
                and str(row.get("fid") or "") != str(keep_fid or "")
            ]
            if not duplicates:
                return
            backup = ingest.resolve_path(
                ["冗余数据", "quark115_dupes", folder_label, time.strftime("%Y%m%d-%H%M%S")]
            )
            for row in duplicates:
                ingest.move(str(row.get("fid") or ""), backup)
            self.log(
                f"清理 CloudDrive 重复上传：{name} ×{len(duplicates)} 已移入安全备份",
                notify=False,
            )
        except Exception as exc:  # noqa: BLE001
            self.log(f"重复文件清理失败：{type(exc).__name__}", notify=False)

    def _finish_movie_cms(self, payload: dict, row: dict, dst: str, folder_cid: str) -> None:
        pick_code = str(row.get("pc") or "")
        if not pick_code:
            raise RuntimeError("115 未返回 pick_code")
        local_dir = str(payload.get("local_dir") or "").rstrip("/")
        folder_name = str(payload.get("folder_name") or os.path.basename(local_dir))
        ext = os.path.splitext(dst)[1].lstrip(".").lower() or "mkv"
        stem = os.path.splitext(dst)[0]
        strm_path = os.path.join(local_dir, stem + ".strm")
        os.makedirs(local_dir, exist_ok=True)
        with open(strm_path, "w", encoding="utf-8") as handle:
            handle.write(f"{ingest.STRM_ROOT}/d/{pick_code}.{ext}?/{dst}\n")
        now = int(time.time())
        cms_dir = ingest.local_to_cms(local_dir)
        base = {
            "f_modify_time": int(row.get("te") or now), "p_name": folder_name,
            "pick_code": "", "sha1": "", "size": 0, "is_media_dir": 1, "suffix": "",
            "thumb": "", "local_name": folder_name, "local_path": local_dir,
            "action": "STRM", "status": 1, "sync_time": now, "desc": "夸克跨盘入库",
            "create_time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "last_update_time": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        ingest.cms_upsert({
            **base, "fid": str(folder_cid), "name": folder_name, "pid": "", "is_dir": 1,
            "local_path": os.path.dirname(local_dir), "local_name": folder_name, "action": "DIR",
            "full_y_path": cms_dir,
        })
        ingest.cms_upsert({
            **base, "fid": str(row.get("fid") or ""), "name": dst, "pid": str(folder_cid),
            "pick_code": pick_code, "sha1": str(row.get("sha") or ""),
            "size": int(row.get("s") or 0), "is_dir": 0, "suffix": ext,
            "local_name": stem + ".strm",
            "full_y_path": f"{cms_dir}/{dst}",
        })

    def _wash_movie_files(self, payload: dict, folder_cid: str, new_name: str) -> None:
        folder_name = str(payload.get("folder_name") or "movie")
        local_dir = str(payload.get("local_dir") or "").rstrip("/")
        new_res = ingest.detect_quality(new_name)
        backup = ingest.resolve_path(
            ["冗余数据", "tg_wash_backup", folder_name, time.strftime("%Y%m%d-%H%M%S")]
        )
        moved = 0
        for row in ingest.list_all(folder_cid):
            name = str(row.get("n") or "")
            if not name or name == new_name:
                continue
            if not _truthy(payload.get("replace_all")) and ingest.detect_quality(name) != new_res:
                continue
            fid = str(row.get("fid") or "")
            if not fid:
                continue
            ingest.move(fid, backup)
            moved += 1
            stem = os.path.splitext(name)[0]
            try:
                os.unlink(os.path.join(local_dir, stem + ".strm"))
            except OSError:
                pass
            ingest.cms_delete(f"{ingest.local_to_cms(local_dir)}/{name}")
        if moved:
            self.log(f"旧电影版本 {moved} 个已移入安全备份目录", notify=False)

    def _finalize_tv_wash(self, job: dict, payload: dict, series: dict) -> None:
        job_id = job["id"]
        detail = self.store.get(job_id, detail=True) or {}
        items = detail.get("items") or []
        if not items or any(str(row.get("status") or "") != "done" for row in items):
            self.log(f"任务 {job_id[:8]} 存在失败集，保留旧季文件不搬移", notify=False)
            return
        season = int(payload.get("season") or (items[0].get("season") or 1))
        season_path = ingest.season_local_path(series["id"], season, series["path"])
        season_cid = ingest.resolve_path(self._rel_115_parts(season_path))
        backup = ingest.resolve_path(
            ["冗余数据", "tg_wash_backup", os.path.basename(series["path"]),
             f"Season {season}-" + time.strftime("%Y%m%d-%H%M%S")]
        )
        cloud_rows = ingest.list_all(season_cid)
        moved = 0
        for item in items:
            episode = int(item.get("episode") or 0)
            new_name = str(item.get("dst") or "")
            pattern = re.compile(rf"S{season:02d}E{episode:02d}", re.IGNORECASE)
            for row in cloud_rows:
                name = str(row.get("n") or "")
                if not name or name == new_name or not pattern.search(name):
                    continue
                fid = str(row.get("fid") or "")
                if not fid:
                    continue
                ingest.move(fid, backup)
                moved += 1
                try:
                    os.unlink(os.path.join(season_path, os.path.splitext(name)[0] + ".strm"))
                except OSError:
                    pass
                ingest.cms_delete(f"{ingest.local_to_cms(season_path)}/{name}")
        if moved:
            self.log(f"任务 {job_id[:8]} 旧季文件 {moved} 个已移入安全备份目录", notify=False)

    # -- routes --------------------------------------------------------
    def _routes(self):
        def active():
            if not self.enabled:
                raise HTTPException(409, "请先启用夸克转 115 插件")

        @self.router.post("/qr")
        def qr_start(user: CurrentUser = Depends(require_admin)):
            active()
            return self._qr_start()

        @self.router.get("/qr/{token}")
        def qr_poll(token: str, user: CurrentUser = Depends(require_admin)):
            active()
            with self._qr_lock:
                entry = self._qr.get(token)
            if not entry:
                raise HTTPException(410, "二维码已过期，请重新获取")
            if time.time() - entry["created"] > 600:
                with self._qr_lock:
                    self._qr.pop(token, None)
                raise HTTPException(410, "二维码已过期，请重新获取")
            try:
                response = entry["session"].get(
                    "https://uop.quark.cn/cas/ajax/getServiceTicketByQrcodeToken",
                    params={"token": token, "client_id": "532", "v": "1.2"},
                    headers={"User-Agent": self.QR_UA},
                    timeout=15,
                )
                payload = response.json()
            except (requests.RequestException, ValueError):
                raise HTTPException(502, "查询扫码状态失败") from None
            status = _as_int(payload.get("status"), 0)
            members = ((payload.get("data") or {}).get("members") or {}) if isinstance(payload, dict) else {}
            ticket = str(members.get("service_ticket") or "")
            if status == 2000000 and ticket:
                try:
                    nickname = self._qr_exchange(entry["session"], ticket)
                finally:
                    with self._qr_lock:
                        self._qr.pop(token, None)
                return {"status": "confirmed", "nickname": nickname or "夸克已登录"}
            if status == 50004002:
                return {"status": "scanned", "message": "已扫码，请在手机上确认"}
            if status in (50004003, 50004004):
                with self._qr_lock:
                    self._qr.pop(token, None)
                raise HTTPException(410, "二维码已失效，请重新获取")
            return {"status": "waiting", "message": "等待扫码"}

        @self.router.get("/qr/{token}/image")
        def qr_image(token: str, user: CurrentUser = Depends(require_admin)):
            active()
            with self._qr_lock:
                entry = self._qr.get(token)
            if not entry:
                raise HTTPException(410, "二维码已过期，请重新获取")
            image = qrcode.make(entry["url"])
            buffer = io.BytesIO()
            image.save(buffer, format="PNG")
            return Response(
                content=buffer.getvalue(),
                media_type="image/png",
                headers={"Cache-Control": "no-store"},
            )

        @self.router.get("/status")
        def status(user: CurrentUser = Depends(require_admin)):
            active()
            cfg = self.settings()
            cookie = self._cookie()
            quark = {"ok": False, "error": "" if cookie else "未配置 Cookie"}
            if cookie:
                try:
                    profile = QuarkClient(cookie, persist=self._persist_cookie).profile()
                    quark = {"ok": True, **profile}
                except Exception as exc:  # noqa: BLE001
                    quark = {"ok": False, "error": str(exc)}
            staging = cfg["staging_dir"]
            free = 0
            try:
                free = shutil.disk_usage(staging).free
            except OSError:
                pass
            return {
                "cookie_configured": bool(cookie),
                "cloud_root": cfg["cloud_root"],
                "cloud_ok": os.path.isdir(cfg["cloud_root"]),
                "staging_free": free,
                "staging_free_text": _human_size(free),
                "quark": quark,
                "current": self._current_job,
                "worker_alive": bool(self._thread and self._thread.is_alive()),
            }

        @self.router.post("/parse")
        async def parse_share(request: Request, user: CurrentUser = Depends(require_admin)):
            active()
            cookie = self._cookie()
            if not cookie:
                raise HTTPException(409, "请先在插件配置中填写夸克 Cookie")
            body = await request.json()
            share = parse_share_text(body.get("share") or "")
            if not share.get("pwd_id"):
                raise HTTPException(422, "未识别到夸克分享链接")
            passcode = str(body.get("passcode") or share.get("passcode") or "").strip()
            client = QuarkClient(cookie, persist=self._persist_cookie)
            try:
                stoken = client.share_token(share["pwd_id"], passcode)
                title = client.share_title(share["pwd_id"], stoken)
                files = self._collect_share_files(client, share["pwd_id"], stoken)
            except QuarkError as exc:
                raise HTTPException(409, str(exc)) from None
            return {
                "pwd_id": share["pwd_id"],
                "passcode": passcode,
                "title": title,
                "files": files,
                "count": len(files),
            }

        @self.router.get("/series")
        def gap_series(q: str = "", limit: int = 300, user: CurrentUser = Depends(require_admin)):
            active()
            return {"items": self._gap_series(q, limit)}

        @self.router.post("/jobs")
        async def create_job(request: Request, user: CurrentUser = Depends(require_admin)):
            active()
            body = await request.json()
            try:
                series_id = str(body.get("series_id") or "").strip()
                share = str(body.get("share_url") or "").strip()
                passcode = str(body.get("passcode") or "").strip()
                rows = body.get("items")
                if not series_id.isdigit() or not share or not isinstance(rows, list) or not rows:
                    raise ValueError("参数不完整")
                if len(rows) > 100:
                    raise ValueError("单个任务最多 100 个文件")
                series = ingest.series_info(series_id)
                items = []
                for row in rows:
                    fid = str(row.get("fid") or "").strip()
                    name = str(row.get("name") or "").strip()
                    season = _as_int(row.get("season"), 0)
                    episode = _as_int(row.get("episode"), 0)
                    size = _as_int(row.get("size"), 0)
                    if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", fid) or not name or season <= 0 or episode <= 0 or size <= 0:
                        raise ValueError("文件或集数无效")
                    items.append({
                        "fid": fid,
                        "fid_token": str(row.get("fid_token") or ""),
                        "name": name,
                        "size": size,
                        "season": season,
                        "episode": episode,
                        "dst": ingest.build_dst(series["name"], season, episode, name),
                    })
                job_id = self.store.create(
                    series_id=series["id"], series_name=series["name"],
                    share_url=share, passcode=passcode, items=items,
                )
            except (ValueError, ingest.IngestError) as exc:
                raise HTTPException(422, str(exc)) from None
            return {"id": job_id}

        @self.router.get("/jobs")
        def list_jobs(limit: int = 20, user: CurrentUser = Depends(require_admin)):
            active()
            return {"items": self.store.list(limit)}

        @self.router.get("/jobs/{job_id}")
        def get_job(job_id: str, user: CurrentUser = Depends(require_admin)):
            active()
            job = self.store.get(job_id, detail=True)
            if not job:
                raise HTTPException(404, "任务不存在")
            return job

        @self.router.post("/jobs/{job_id}/cancel")
        def cancel_job(job_id: str, user: CurrentUser = Depends(require_admin)):
            active()
            job = self.store.get(job_id)
            if not job:
                raise HTTPException(404, "任务不存在")
            if job["status"] in ("done", "failed", "canceled"):
                raise HTTPException(409, "任务已结束")
            self.store.request_cancel(job_id)
            return {"ok": True}

        @self.router.post("/jobs/{job_id}/retry")
        def retry_job(job_id: str, user: CurrentUser = Depends(require_admin)):
            active()
            job = self.store.get(job_id)
            if not job:
                raise HTTPException(404, "任务不存在")
            if job["status"] == "running":
                raise HTTPException(409, "任务正在运行")
            count = self.store.reset_failed(job_id)
            return {"ok": True, "reset": count}

    # -- helpers -------------------------------------------------------
    def _collect_share_files(self, client: QuarkClient, pwd_id: str, stoken: str) -> list[dict]:
        files: list[dict] = []
        queue = [("0", "")]
        seen = set()
        while queue and len(files) < 2000:
            cid, prefix = queue.pop(0)
            if cid in seen:
                continue
            seen.add(cid)
            entries = client.share_entries(
                pwd_id, stoken, cid=cid, recursive=False, max_entries=1000
            )
            for entry in entries:
                path = f"{prefix}{entry['name']}"
                if entry["is_dir"]:
                    queue.append((entry["cid"], f"{path}/"))
                    continue
                ext = os.path.splitext(entry["name"])[1].lower()
                if ext not in VIDEO_EXTS:
                    continue
                season, episode = self._guess_episode(path)
                files.append({
                    "fid": entry["fid"],
                    "fid_token": entry.get("fid_token", ""),
                    "name": entry["name"],
                    "path": path,
                    "size": entry["size"],
                    "size_text": _human_size(entry["size"]),
                    "season": season,
                    "episode": episode,
                })
        return files

    @staticmethod
    def _guess_episode(path: str) -> tuple[int, int]:
        text = str(path or "")
        match = re.search(r"[Ss](\d{1,2})\s*[Ee](\d{1,3})", text)
        if match:
            return int(match.group(1)), int(match.group(2))
        match = re.search(r"第\s*(\d{1,3})\s*[集话]", text)
        if match:
            season = re.search(r"[Ss]eason\s*(\d{1,2})|第\s*(\d{1,2})\s*季", text)
            sn = 0
            if season:
                sn = int(season.group(1) or season.group(2) or 0)
            return sn, int(match.group(1))
        match = re.search(r"(?:^|[^A-Za-z])E(?:P)?\s*(\d{1,3})(?:[^0-9]|$)", text)
        if match:
            return 0, int(match.group(1))
        return 0, 0

    def _gap_series(self, q: str, limit: int) -> list[dict]:
        try:
            with sqlite3.connect(GAP_DB, timeout=15) as conn:
                row = conn.execute(
                    "select result_json from gap_scan_cache order by id desc limit 1"
                ).fetchone()
        except sqlite3.Error:
            return []
        if not row:
            return []
        try:
            result = json.loads(row[0])
        except (TypeError, ValueError):
            return []
        query = str(q or "").strip().lower()
        items = []
        for series in result if isinstance(result, list) else []:
            name = str(series.get("series_name") or "")
            if query and query not in name.lower():
                continue
            gaps = [
                {"s": _as_int(g.get("season"), 0), "e": _as_int(g.get("episode"), 0)}
                for g in (series.get("gaps") or [])
                if _as_int(g.get("season"), 0) > 0 and _as_int(g.get("episode"), 0) > 0
            ]
            if not gaps:
                continue
            items.append({
                "series_id": str(series.get("series_id") or ""),
                "name": name,
                "year": series.get("year") or "",
                "library": series.get("library_name") or "",
                "gap_count": len(gaps),
                "gaps": gaps[:600],
            })
        items.sort(key=lambda item: (-item["gap_count"], item["name"]))
        return items[: max(1, min(600, int(limit or 300)))]

