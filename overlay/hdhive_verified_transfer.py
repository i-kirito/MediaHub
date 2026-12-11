from __future__ import annotations

import asyncio
import re
from pathlib import PurePosixPath
from urllib.parse import parse_qs, urlsplit

from overlay.season_preview import is_auxiliary_archive


ACCEPTED_VIDEO = {"mkv", "mp4"}
DISC_IMAGE = {"iso", "img"}
TRANSFERABLE_MEDIA = ACCEPTED_VIDEO | DISC_IMAGE
BLOCKED_MEDIA = {"m2ts", "mts", "ts", "vob", "avi", "wmv", "rmvb", "rm", "m4v", "mov", "webm", "zip", "rar", "7z"}


class PreviewFailure(RuntimeError):
    pass


class UnlockConfirmationRequired(RuntimeError):
    def __init__(self, resource: dict):
        super().__init__("该资源尚未解锁，需要确认后读取文件并转存")
        self.resource = resource


def parse_credentials(response: dict) -> tuple[str, str]:
    data = response.get("data") or {}
    if not isinstance(data, dict):
        raise PreviewFailure("影巢返回的分享信息格式异常")
    parsed = urlsplit(str(data.get("full_url") or data.get("url") or ""))
    if parsed.scheme != "https" or parsed.hostname not in {"115.com", "www.115.com", "115cdn.com", "www.115cdn.com", "115.com.cn"}:
        raise PreviewFailure("影巢没有返回有效的 115 分享链接")
    matched = re.fullmatch(r"/(?:s|sharing)/([A-Za-z0-9]{3,64})/?", parsed.path)
    if not matched:
        raise PreviewFailure("115 分享链接格式无法识别")
    code = str(data.get("access_code") or data.get("receive_code") or (parse_qs(parsed.query).get("password") or [""])[0]).strip()
    if code and not re.fullmatch(r"[A-Za-z0-9]{1,16}", code):
        raise PreviewFailure("115 分享提取码格式异常")
    return matched.group(1), code


async def read_share_tree(client, share_code: str, receive_code: str) -> list[dict]:
    files: list[dict] = []
    visited: set[str] = set()

    async def walk(folder_id: str, prefix: str, depth: int):
        if depth > 12 or folder_id in visited or len(visited) >= 500:
            raise PreviewFailure("分享目录过深或存在循环，无法完整校验")
        visited.add(folder_id)
        offset = 0
        while True:
            response = await client.get_share_snap(share_code, receive_code, cid=folder_id, offset=offset, limit=100)
            if not isinstance(response, dict) or not response.get("state"):
                raise PreviewFailure("115 文件清单读取失败，请检查分享有效性和 115 登录状态")
            data = response.get("data") or {}
            batch = data.get("list") if isinstance(data, dict) else None
            if not isinstance(batch, list):
                raise PreviewFailure("115 文件清单格式异常")
            total = int(data.get("count") or 0)
            if not batch:
                if total > offset:
                    raise PreviewFailure("115 文件清单分页不完整")
                break
            for item in batch:
                if not isinstance(item, dict):
                    raise PreviewFailure("115 文件条目格式异常")
                name = str(item.get("n") or item.get("name") or item.get("file_name") or "").strip()
                if not name or name in {".", ".."} or "/" in name or "\\" in name:
                    raise PreviewFailure("115 文件名无法安全校验")
                path = f"{prefix}/{name}" if prefix else name
                folder = str(item.get("fc", "1")) == "0" or bool(item.get("cid") and not item.get("fid"))
                if folder:
                    if not item.get("cid"):
                        raise PreviewFailure("115 子目录缺少标识")
                    await walk(str(item["cid"]), path, depth + 1)
                else:
                    files.append({"name": name, "path": path, "size": max(0, int(item.get("s") or item.get("size") or 0)), "extension": PurePosixPath(name).suffix.lower().lstrip(".")})
                    if len(files) > 10000:
                        raise PreviewFailure("分享超过 10000 个文件，已停止不完整转存")
            offset += len(batch)
            if total and offset >= total:
                break
            if len(batch) < 100:
                if total > offset:
                    raise PreviewFailure("115 文件清单分页不完整")
                break

    await asyncio.wait_for(walk("0", "", 0), timeout=60)
    return files


def validate_files(
    files: list[dict],
    tmdb_id: int,
    seasons: list[int] | None = None,
    *,
    allow_missing_season_marker: bool = False,
) -> None:
    videos = [item for item in files if item["extension"] in TRANSFERABLE_MEDIA]
    invalid = [
        item for item in files
        if item["extension"] in BLOCKED_MEDIA
        and not is_auxiliary_archive(item.get("path") or item.get("name") or "")
    ]
    if invalid:
        raise PreviewFailure(f"资源包含不接受的格式 {invalid[0]['extension'].upper()}，已停止转存；请选择 MKV/MP4/ISO 资源")
    if not videos:
        raise PreviewFailure("资源中没有可转存的视频文件（MKV/MP4/ISO），已停止转存")
    if seasons:
        # Chinese titles are commonly concatenated directly with SxxExx
        # (for example 暗黑者S01E25.mp4). Python's \b does not see a word
        # boundary between a CJK character and S, so use an ASCII token
        # boundary while still rejecting markers embedded in Latin words.
        found = {
            int(match)
            for item in videos
            for match in re.findall(
                r"(?i)(?:(?<![A-Za-z0-9])S|Season[ ._-]*)(\d{1,3})(?=E|\b|[ ._/-])",
                item["path"],
            )
        }
        if not found and allow_missing_season_marker:
            # 分季别名资源使用提供方自己的季号与文件名（例如《二号交通站》
            # 的 S01 资源发布为 01.mp4），季数已由别名检索与标题映射确认。
            return
        if not set(seasons).issubset(found):
            raise PreviewFailure("具体文件名未覆盖目标季数，已停止转存")


async def prepare_share(hdhive, cloud, slug: str, tmdb_id: int, media_type: str, *, keyword: str = "", allow_unlock: bool = False, max_points: int | None = None) -> dict:
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,128}", slug) or media_type not in {"tv", "movie"}:
        raise PreviewFailure("缺少有效媒体类型或资源标识，无法读取资源")
    rows = await hdhive._get_resources(int(tmdb_id), media_type) if int(tmdb_id or 0) > 0 else []
    resource = next((row for row in rows if isinstance(row, dict) and str(row.get("slug")) == slug), None)
    tmdb_matched = resource is not None
    if resource is None and str(keyword or "").strip():
        rows = await hdhive.search(keyword=str(keyword).strip(), tmdb_id=0, emby_item_id="", media_type=media_type)
        resource = next((row for row in rows if isinstance(row, dict) and str(row.get("slug")) == slug), None)
    if resource is None:
        raise PreviewFailure("未能重新取得所选资源的解锁状态和积分，请刷新资源列表后重试")
    pan_type = str(resource.get("pan_type") or "").strip().lower()
    if pan_type == "ed2k" or resource.get("is_ed2k") is True:
        return {
            "ed2k_offline": True,
            "files": [],
            "share_code": "",
            "receive_code": "",
            "previously_unlocked": resource.get("is_unlocked") is True,
            "identity_warning": "ED2K/磁力链接资源，115 无法免解锁预览文件；转存时将提交 115 离线下载",
        }
    warning = "" if tmdb_matched else "TMDB 归属未确认，已按片名找到所选资源，可继续预览和转存"
    source = resource.get("source") or []
    source_text = " ".join(str(value) for value in source) if isinstance(source, list) else str(source)
    if re.search(r"(?<![A-Za-z0-9])ISO(?![A-Za-z0-9])", source_text, re.IGNORECASE) and not re.search(r"(?<![A-Za-z0-9])REMUX(?![A-Za-z0-9])", source_text, re.IGNORECASE):
        warning = "；".join(part for part in (warning, "该资源标记为 ISO 原盘，转存后 Emby 可能无法直接播放，请自行确认") if part)
    unlocked = resource.get("is_unlocked") is True
    if not unlocked:
        points = resource.get("unlock_points")
        if points is None or isinstance(points, bool):
            raise PreviewFailure("未获得明确的解锁积分，已停止解锁")
        try:
            points = int(points)
        except (TypeError, ValueError):
            raise PreviewFailure("解锁积分格式异常，已停止解锁") from None
        if points < 0:
            raise PreviewFailure("解锁积分格式异常，已停止解锁")
        if not allow_unlock or max_points is None or points > max_points:
            raise UnlockConfirmationRequired({"slug": slug, "title": str(resource.get("title") or ""), "unlock_points": points, "identity_warning": warning})
    response = await hdhive.unlock(slug)
    if not isinstance(response, dict) or response.get("success") is False:
        raise PreviewFailure("CMS 未能返回资源分享链接，请检查影巢授权或解锁记录")
    share_code, receive_code = parse_credentials(response)
    files = await read_share_tree(cloud, share_code, receive_code)
    identifiers = {int(value) for item in files for value in re.findall(r"tmdb[-_ =]+(\d+)", item["path"], re.IGNORECASE)}
    if int(tmdb_id or 0) > 0 and identifiers - {int(tmdb_id)}:
        warning = "；".join(part for part in (warning, "文件名中的 TMDB 与当前条目不同，可继续预览和转存，请按文件内容选择") if part)
    return {"files": files, "share_code": share_code, "receive_code": receive_code, "previously_unlocked": unlocked, "identity_warning": warning}


def public_preview(prepared: dict) -> dict:
    if prepared.get("ed2k_offline"):
        return {
            "files": [],
            "file_count": 0,
            "returned_count": 0,
            "truncated": False,
            "preview_available": False,
            "preview_reason": "ed2k_offline_resource",
            "preview_source": "ed2k_offline",
            "preview_source_label": "ED2K 离线资源",
            "identity_warning": prepared.get("identity_warning", ""),
        }
    files = prepared["files"]
    accepted = any(item["extension"] in TRANSFERABLE_MEDIA for item in files)
    blocked = any(
        item["extension"] in BLOCKED_MEDIA
        and not is_auxiliary_archive(item.get("path") or item.get("name") or "")
        for item in files
    )
    return {"files": files, "file_count": len(files), "returned_count": len(files), "truncated": False, "preview_available": accepted and not blocked, "preview_reason": "no_mkv_mp4" if not accepted or blocked else "cms_owned_115_share", "preview_source": "cms_owned_115_share", "preview_source_label": "115 完整文件清单", "identity_warning": prepared.get("identity_warning", "")}


async def transfer_prepared(
    cloud,
    prepared: dict,
    folder_id: str,
    tmdb_id: int,
    seasons: list[int] | None = None,
    *,
    allow_missing_season_marker: bool = False,
) -> dict:
    validate_files(
        prepared["files"],
        tmdb_id,
        seasons,
        allow_missing_season_marker=allow_missing_season_marker,
    )
    response = await cloud.transfer_from_share(prepared["share_code"], prepared["receive_code"], folder_id)
    if not isinstance(response, dict) or not response.get("state"):
        error = str((response or {}).get("error") or "115 未确认转存结果")
        raise PreviewFailure(f"转存未确认成功：{error[:160]}")
    data = dict(response)
    data.update({"_share_code": prepared["share_code"], "_receive_code": prepared["receive_code"], "_target_folder": folder_id})
    return {"status": "transferred", "message": f"已核对 {len(prepared['files'])} 个文件并提交 115 转存，等待入库", "data": data, "verified_file_count": len(prepared["files"]), "identity_warning": prepared.get("identity_warning", ""), "transfer": {"files": prepared["files"]}}
