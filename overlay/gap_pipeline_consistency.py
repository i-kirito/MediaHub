"""Use CMS/STRM evidence before reporting a media gap as downloadable.

The gap scanner can only see Emby.  A file that already exists in the 115
source and has a valid local STRM can still be absent from Emby's index, and a
CMS STRM row can be waiting for its file to land.  This module classifies
those cases separately so the UI does not turn a sync/index delay into a new
download.
"""
from __future__ import annotations

import asyncio
import difflib
import functools
import json
import logging
import os
import re
import sqlite3
import stat
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any, Callable, Iterable
from urllib.parse import quote

logger = logging.getLogger(__name__)

DEFAULT_CMS_DB = "/cms-config/cms-online.db"
INVENTORY_TTL_SECONDS = 300.0
PENDING_STATES = frozenset({
    "emby_stale",
    "cms_pending",
    "strm_missing",
    "strm_unreadable",
    "cms_partial",
    "pipeline_unknown",
})
REPAIR_STATES = frozenset({"cms_pending", "strm_missing", "cms_partial"})
MEDIA_WRITE_ROOT = "/media/115/115影视"
PIPELINE_PEERS_PREFIX = "__gap_peer_inventory__:"
_TMDB_RE = re.compile(r"\{tmdbid=(\d+)\}", re.IGNORECASE)
_SE_RE = re.compile(
    r"(?<![a-z0-9])s[ ._-]*(\d{1,4})[ ._-]*e[ ._-]*(\d{1,5})(?!\d)",
    re.IGNORECASE,
)
_EP_RE = re.compile(r"(?<![a-z0-9])e(?:p)?[ ._-]*(\d{1,5})(?!\d)", re.IGNORECASE)
_CN_RE = re.compile(
    r"第\s*(\d{1,4})\s*季.*?第\s*(\d{1,5})\s*(?:集|期)",
    re.IGNORECASE,
)
_CN_EP_RE = re.compile(r"第\s*(\d{1,5})\s*(?:集|期)", re.IGNORECASE)
_SEASON_DIR_RE = re.compile(r"(?:^|/)season[ ._-]*(\d{1,4})(?:/|$)", re.IGNORECASE)
_SEASON_NAME_RE = re.compile(r"第\s*(\d{1,4})\s*季", re.IGNORECASE)
_BARE_EP_RE = re.compile(r"^\s*(\d{1,5})(?:\.strm)?\s*$", re.IGNORECASE)
_BRACKET_EP_RE = re.compile(r"(?<!\d)\[(\d{1,5})\](?!\d)")
_TRAILING_EP_RE = re.compile(r"(?:^|[_. ])(\d{1,5})(?:\.strm)?$", re.IGNORECASE)
_SPECIAL_EP_RE = re.compile(
    r"(?:(?<![a-z0-9])s[ ._-]*\d{1,4}[ ._-]*e0+|\bep?[ ._-]*0+|第\s*0+\s*(?:集|期))"
    r"(?!\d)",
    re.IGNORECASE,
)
_MOVIE_PATH_RE = re.compile(r"(?:^|/)电影(?:/|$)", re.IGNORECASE)
_EPISODE_RANGE_RE = re.compile(
    r"(?:e(?:p)?[ ._-]*)?(\d{1,5})\s*(?:-|~|–|—|至)\s*"
    r"(?:e(?:p)?[ ._-]*)?(\d{1,5})(?![0-9a-z])",
    re.IGNORECASE,
)


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        if isinstance(value, bool):
            return default
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def _tmdb_from_path(path: Any) -> int:
    match = _TMDB_RE.search(str(path or ""))
    return _safe_int(match.group(1), 0) if match else 0


def parse_episode(local_path: Any, local_name: Any) -> tuple[int, int] | None:
    """Return ``(season, episode)`` from a CMS STRM path or filename."""
    name = str(local_name or "").strip()
    path = str(local_path or "").strip()
    if _MOVIE_PATH_RE.search(path):
        return None
    match = _SE_RE.search(name)
    if match:
        season, episode = _safe_int(match.group(1), 0), _safe_int(match.group(2), 0)
        if season >= 0 and episode > 0:
            return season, episode
    match = _CN_RE.search(name)
    if match:
        season, episode = _safe_int(match.group(1), 0), _safe_int(match.group(2), 0)
        if season >= 0 and episode > 0:
            return season, episode
    season_match = _SEASON_DIR_RE.search(path.replace("\\", "/"))
    if season_match:
        season = _safe_int(season_match.group(1), 0)
        for pattern in (_CN_EP_RE, _EP_RE, _BARE_EP_RE, _BRACKET_EP_RE, _TRAILING_EP_RE):
            episode_match = pattern.search(name)
            if not episode_match:
                continue
            episode = _safe_int(episode_match.group(1), 0)
            if episode > 0:
                return season, episode
    name_season = _SEASON_NAME_RE.search(name)
    if name_season:
        season = _safe_int(name_season.group(1), 0)
        for pattern in (_CN_EP_RE, _BARE_EP_RE, _BRACKET_EP_RE, _TRAILING_EP_RE):
            episode_match = pattern.search(name)
            if not episode_match:
                continue
            episode = _safe_int(episode_match.group(1), 0)
            if episode > 0:
                return season, episode
    bracket_match = _BRACKET_EP_RE.search(name)
    if bracket_match:
        episode = _safe_int(bracket_match.group(1), 0)
        if episode > 0:
            return 1, episode
    return None


def parse_episodes(local_path: Any, local_name: Any) -> list[tuple[int, int]]:
    """Expand a CMS STRM name that contains a contiguous episode range."""
    parsed = parse_episode(local_path, local_name)
    if not parsed:
        return []
    season, first = parsed
    match = _EPISODE_RANGE_RE.search(str(local_name or ""))
    if not match:
        return [parsed]
    start = _safe_int(match.group(1), 0)
    end = _safe_int(match.group(2), 0)
    if start != first or end <= first or end - first > 1000:
        return [parsed]
    return [(season, episode) for episode in range(first, end + 1)]


def _season_from_path(path: Any) -> int:
    match = _SEASON_DIR_RE.search(str(path or "").replace("\\", "/"))
    return _safe_int(match.group(1), 0) if match else -1


def _season_from_name(name: Any) -> int:
    text = str(name or "")
    for pattern in (_SE_RE, _CN_RE, _SEASON_NAME_RE):
        match = pattern.search(text)
        if match:
            return _safe_int(match.group(1), -1)
    return -1


def _is_special_only(name: Any) -> bool:
    return bool(_SPECIAL_EP_RE.search(str(name or "")))


def _broker_file_state(path: str) -> str:
    """Ask the root media broker when the app user cannot inspect a bind mount."""
    try:
        from .media_stat import query

        is_file, _size = query(path)
    except (ImportError, OSError, PermissionError, ValueError):
        return ""
    return "present" if is_file else "missing"


@dataclass(frozen=True, slots=True)
class PipelineRow:
    tmdb_id: int
    season: int
    episode: int
    local_path: str
    local_name: str
    status: int
    source_dir: str = ""
    row_id: int = 0
    name: str = ""
    pick_code: str = ""
    suffix: str = ""
    full_y_path: str = ""

    @property
    def file_path(self) -> str:
        if not self.local_path:
            return self.local_name
        if not self.local_name:
            return self.local_path
        return os.path.join(self.local_path, self.local_name)


@dataclass
class PipelineInventory:
    available: bool = True
    error: str = ""
    loaded_at: float = field(default_factory=time.monotonic)
    rows: list[PipelineRow] = field(default_factory=list)
    by_episode: dict[tuple[int, int, int], list[PipelineRow]] = field(default_factory=dict)
    by_season: dict[tuple[int, int], dict[int, list[PipelineRow]]] = field(default_factory=dict)
    movie_rows: dict[int, list[PipelineRow]] = field(default_factory=dict)
    unparsed_seasons: dict[tuple[int, int], list[PipelineRow]] = field(default_factory=dict)
    unparsed_series: dict[int, list[PipelineRow]] = field(default_factory=dict)
    strm_domain: str = ""
    strm_keep_suffix: bool = True
    strm_type: str = "pick_code_name"

    @classmethod
    def from_rows(cls, rows: Iterable[PipelineRow], *, available: bool = True,
                  error: str = "") -> "PipelineInventory":
        inventory = cls(available=available, error=error)
        for row in rows:
            inventory.add_row(row)
        return inventory

    def add_row(self, row: PipelineRow) -> None:
        if not row.tmdb_id:
            return
        self.rows.append(row)
        if row.episode > 0:
            key = (row.tmdb_id, row.season, row.episode)
            self.by_episode.setdefault(key, []).append(row)
            self.by_season.setdefault((row.tmdb_id, row.season), {}).setdefault(
                row.episode, []
            ).append(row)
            return
        if row.season >= 0 and not _MOVIE_PATH_RE.search(row.local_path):
            self.unparsed_seasons.setdefault((row.tmdb_id, row.season), []).append(row)
            return
        self.movie_rows.setdefault(row.tmdb_id, []).append(row)
        if not _MOVIE_PATH_RE.search(row.local_path):
            self.unparsed_series.setdefault(row.tmdb_id, []).append(row)

    def _file_state(self, path: str, file_exists: Callable[[str], bool]) -> str:
        """Return present, unreadable, or missing without trusting mode alone."""
        if not path:
            return "missing"
        try:
            if file_exists(path):
                if file_exists is os.path.isfile and not os.access(path, os.R_OK):
                    broker_state = _broker_file_state(path)
                    return broker_state or "unreadable"
                return "present"
        except PermissionError:
            broker_state = _broker_file_state(path)
            return broker_state or "unreadable"
        except OSError:
            pass
        if file_exists is os.path.isfile:
            broker_state = _broker_file_state(path)
            if broker_state:
                return broker_state
        try:
            metadata = os.stat(path)
        except PermissionError:
            return "unreadable"
        except OSError:
            parent = os.path.dirname(path)
            while parent and parent != os.path.dirname(parent):
                try:
                    parent_metadata = os.stat(parent)
                except PermissionError:
                    return "unreadable"
                except OSError:
                    parent = os.path.dirname(parent)
                    continue
                if stat.S_ISDIR(parent_metadata.st_mode) and not os.access(
                    parent, os.R_OK | os.X_OK
                ):
                    return "unreadable"
                break
            return "missing"
        if stat.S_ISREG(metadata.st_mode):
            return "present" if os.access(path, os.R_OK) else "unreadable"
        return "missing"

    def classify_episode(
        self,
        tmdb_id: Any,
        season: Any,
        episode: Any,
        *,
        file_exists: Callable[[str], bool] = os.path.isfile,
        allowed_roots: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        tmdb_num = _safe_int(tmdb_id, 0)
        season_num = _safe_int(season, -1)
        episode_num = _safe_int(episode, -1)
        if not self.available:
            return {
                "state": "pipeline_unknown",
                "pending": False,
                "message": "CMS/STRM 索引暂不可用，保留缺口等待复核",
                "path": "",
            }
        rows = [
            row for row in self.by_episode.get((tmdb_num, season_num, episode_num), [])
            if _path_under_roots(row.file_path, allowed_roots)
        ]
        if not rows:
            if (
                (tmdb_num, season_num) in self.unparsed_seasons
                or tmdb_num in self.unparsed_series
            ):
                return {
                    "state": "pipeline_unknown",
                    "pending": True,
                    "message": "CMS 有该剧/季 STRM，但编号无法确认，等待复核",
                    "path": "",
                }
            return {
                "state": "source_missing",
                "pending": False,
                "message": "CMS/STRM 中没有该集记录，按源缺失处理",
                "path": "",
            }
        states = [(row, self._file_state(row.file_path, file_exists)) for row in rows]
        live = [row for row, state in states if state == "present"]
        if live:
            return {
                "state": "emby_stale",
                "pending": True,
                "message": "STRM 已存在，Emby 尚未识别，等待刷新入库",
                "path": live[0].file_path,
            }
        blocked = [row for row, state in states if state == "unreadable"]
        if blocked:
            return {
                "state": "strm_unreadable",
                "pending": True,
                "message": "CMS 已登记，但本地 STRM 不可访问，等待修复权限或挂载",
                "path": blocked[0].file_path,
            }
        if any(row.status == 0 for row in rows):
            return {
                "state": "cms_pending",
                "pending": True,
                "message": "CMS 已登记，STRM 尚未生成，等待同步完成",
                "path": rows[0].file_path,
            }
        return {
            "state": "strm_missing",
            "pending": True,
            "message": "CMS 有 STRM 记录但本地文件缺失，等待重建",
            "path": rows[0].file_path,
        }

    def classify_season(
        self,
        tmdb_id: Any,
        season: Any,
        expected_episodes: Any = None,
        *,
        file_exists: Callable[[str], bool] = os.path.isfile,
        allowed_roots: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        if not self.available:
            return {
                "state": "pipeline_unknown",
                "pending": False,
                "message": "CMS/STRM 索引暂不可用，保留整季缺口等待复核",
                "path": "",
            }
        tmdb_num = _safe_int(tmdb_id, 0)
        season_num = _safe_int(season, -1)
        raw_episode_map = self.by_season.get((tmdb_num, season_num), {})
        episode_map = {
            ep_num: matched
            for ep_num, ep_rows in raw_episode_map.items()
            if (matched := [r for r in ep_rows if _path_under_roots(r.file_path, allowed_roots)])
        }
        expected = max(0, _safe_int(expected_episodes, 0))
        if not episode_map:
            if (
                (tmdb_num, season_num) in self.unparsed_seasons
                or tmdb_num in self.unparsed_series
            ):
                return {
                    "state": "pipeline_unknown",
                    "pending": True,
                    "message": "CMS 有该季 STRM，但编号无法确认，等待复核",
                    "path": "",
                }
            return {
                "state": "source_missing",
                "pending": False,
                "message": "CMS/STRM 中没有该季记录，按源缺失处理",
                "path": "",
            }
        live_numbers: list[int] = []
        blocked_numbers: list[int] = []
        for number, rows in episode_map.items():
            states = [self._file_state(row.file_path, file_exists) for row in rows]
            if "present" in states:
                live_numbers.append(number)
            elif "unreadable" in states:
                blocked_numbers.append(number)
        live_numbers.sort()
        blocked_numbers.sort()
        if expected and len(live_numbers) >= expected and all(
            number in live_numbers for number in range(1, expected + 1)
        ):
            return {
                "state": "emby_stale",
                "pending": True,
                "message": "整季 STRM 已存在，Emby 尚未识别，等待刷新入库",
                "path": episode_map[live_numbers[0]][0].file_path,
            }
        if blocked_numbers:
            confirmed = f"已确认 {len(live_numbers)} 集，另有 " if live_numbers else "其中 "
            return {
                "state": "strm_unreadable",
                "pending": True,
                "message": (
                    f"CMS 有整季记录，{confirmed}{len(blocked_numbers)} 集不可访问，"
                    "等待修复权限或挂载"
                ),
                "path": episode_map[blocked_numbers[0]][0].file_path,
            }
        if live_numbers:
            return {
                "state": "cms_partial",
                "pending": False,
                "message": f"CMS/STRM 仅确认 {len(live_numbers)} 集，整季仍不完整",
                "path": episode_map[live_numbers[0]][0].file_path,
            }
        if any(row.status == 0 for rows in episode_map.values() for row in rows):
            return {
                "state": "cms_pending",
                "pending": True,
                "message": "整季已在 CMS 登记，STRM 尚未生成",
                "path": "",
            }
        return {
            "state": "strm_missing",
            "pending": True,
            "message": "CMS 有整季记录但本地 STRM 缺失，等待重建",
            "path": "",
        }

    def classify_movie(
        self,
        tmdb_id: Any,
        *,
        file_exists: Callable[[str], bool] = os.path.isfile,
    ) -> dict[str, Any]:
        if not self.available:
            return {
                "state": "pipeline_unknown",
                "pending": False,
                "message": "CMS/STRM 索引暂不可用，保留电影缺口等待复核",
                "path": "",
            }
        rows = self.movie_rows.get(_safe_int(tmdb_id, 0), [])
        if not rows:
            return {
                "state": "source_missing",
                "pending": False,
                "message": "CMS/STRM 中没有该电影记录，按源缺失处理",
                "path": "",
            }
        states = [(row, self._file_state(row.file_path, file_exists)) for row in rows]
        live = [row for row, state in states if state == "present"]
        if live:
            return {
                "state": "emby_stale",
                "pending": True,
                "message": "STRM 已存在，Emby 尚未识别，等待刷新入库",
                "path": live[0].file_path,
            }
        blocked = [row for row, state in states if state == "unreadable"]
        if blocked:
            return {
                "state": "strm_unreadable",
                "pending": True,
                "message": "CMS 已登记，但本地 STRM 不可访问，等待修复权限或挂载",
                "path": blocked[0].file_path,
            }
        if any(row.status == 0 for row in rows):
            return {
                "state": "cms_pending",
                "pending": True,
                "message": "电影已在 CMS 登记，STRM 尚未生成",
                "path": rows[0].file_path,
            }
        return {
            "state": "strm_missing",
            "pending": True,
            "message": "CMS 有电影记录但本地 STRM 缺失，等待重建",
            "path": rows[0].file_path,
        }


def load_inventory(
    db_path: str | None = None,
    *,
    file_exists: Callable[[str], bool] = os.path.isfile,
) -> PipelineInventory:
    path = str(db_path or os.environ.get("GAP_CMS_DB_PATH") or DEFAULT_CMS_DB)
    if not os.path.isfile(path):
        return PipelineInventory(
            available=False,
            error="CMS 数据库不存在",
        )
    rows: list[PipelineRow] = []
    strm_domain = ""
    strm_keep_suffix = True
    strm_type = "pick_code_name"
    try:
        connection = sqlite3.connect(
            f"file:{path}?mode=ro",
            uri=True,
            timeout=5.0,
        )
        try:
            try:
                config_row = connection.execute(
                    "SELECT config_json FROM cms_config WHERE key = 'core' LIMIT 1"
                ).fetchone()
                core = json.loads(config_row[0] or "{}") if config_row else {}
                strm_config = core.get("strm") if isinstance(core, dict) else {}
                if isinstance(strm_config, dict):
                    strm_domain = str(strm_config.get("DIRECT_115_302_DOMAIN") or "").strip()
                    strm_keep_suffix = bool(strm_config.get("KEEP_SUFFIX", True))
                    strm_type = str(strm_config.get("STRM_TYPE") or "pick_code_name").strip()
            except (sqlite3.Error, ValueError, TypeError):
                pass
            columns = {
                str(row[1])
                for row in connection.execute("PRAGMA table_info(cloud_data)")
            }
            if not {"local_path", "local_name", "status", "action"}.issubset(columns):
                raise sqlite3.DatabaseError("cloud_data schema is incomplete")
            selected = [
                "id" if "id" in columns else "0 AS id",
                "name" if "name" in columns else "'' AS name",
                "pick_code" if "pick_code" in columns else "'' AS pick_code",
                "suffix" if "suffix" in columns else "'' AS suffix",
                "full_y_path" if "full_y_path" in columns else "'' AS full_y_path",
                "local_path",
                "local_name",
                "status",
            ]
            cursor = connection.execute(
                f"""
                SELECT {", ".join(selected)}
                FROM cloud_data
                WHERE action = 'STRM'
                  AND status IN (0, 1)
                  AND local_path LIKE '%{{tmdbid=%'
                """
            )
            for (
                row_id,
                source_name,
                pick_code,
                suffix,
                full_y_path,
                local_path,
                local_name,
                status,
            ) in cursor:
                local_path = str(local_path or "").strip()
                local_name = str(local_name or "").strip()
                tmdb_id = _tmdb_from_path(local_path)
                if not tmdb_id:
                    continue
                parsed = parse_episodes(local_path, local_name)
                if not parsed and _is_special_only(local_name):
                    continue
                episode_rows = parsed or [(_season_from_path(local_path), 0)]
                for season, episode in episode_rows:
                    row = PipelineRow(
                        tmdb_id=tmdb_id,
                        season=season,
                        episode=episode,
                        local_path=local_path,
                        local_name=local_name,
                        status=_safe_int(status, 0),
                        row_id=_safe_int(row_id, 0),
                        name=str(source_name or "").strip(),
                        pick_code=str(pick_code or "").strip(),
                        suffix=str(suffix or "").strip().lstrip("."),
                        full_y_path=str(full_y_path or "").strip(),
                    )
                    # The first probe here is deliberately cheap; later checks
                    # are narrowed to the few gaps the Emby scan reports.
                    rows.append(row)
        finally:
            connection.close()
    except (OSError, sqlite3.Error) as error:
        logger.info("[Gaps] CMS/STRM 索引读取失败: %s", type(error).__name__)
        return PipelineInventory(
            available=False,
            error="CMS 数据库读取失败",
        )
    inventory = PipelineInventory.from_rows(rows)
    inventory.strm_domain = strm_domain
    inventory.strm_keep_suffix = strm_keep_suffix
    inventory.strm_type = strm_type or "pick_code_name"
    return inventory


_inventory_lock = asyncio.Lock()
_inventory_cache: PipelineInventory | None = None
_inventory_cache_path = ""


async def get_inventory(force: bool = False) -> PipelineInventory:
    global _inventory_cache, _inventory_cache_path
    path = str(os.environ.get("GAP_CMS_DB_PATH") or DEFAULT_CMS_DB)
    async with _inventory_lock:
        now = time.monotonic()
        cached = _inventory_cache
        if (
            not force
            and cached is not None
            and _inventory_cache_path == path
            and now - cached.loaded_at < INVENTORY_TTL_SECONDS
        ):
            return cached
        loaded = await asyncio.to_thread(load_inventory, path)
        _inventory_cache = loaded
        _inventory_cache_path = path
        return loaded


def _path_under_roots(file_path: str, allowed_roots: Iterable[str] | None) -> bool:
    if not allowed_roots:
        return True
    normalized = str(file_path or "").strip().rstrip("/")
    if not normalized:
        return False
    for root in allowed_roots:
        prefix = str(root or "").strip().rstrip("/")
        if prefix and (normalized == prefix or normalized.startswith(prefix + "/")):
            return True
    return False


def _allowed_roots_for_series(series: Any, lib: Any) -> list[str]:
    roots: list[str] = []
    if isinstance(series, dict):
        series_path = str(series.get("Path") or "").strip().rstrip("/")
        if series_path.startswith("/"):
            roots.append(series_path)
    if not roots and isinstance(lib, dict):
        for loc in lib.get("Locations") or []:
            loc_str = str(loc or "").strip().rstrip("/")
            if loc_str.startswith("/"):
                roots.append(loc_str)
    return roots


def apply_pipeline_evidence(
    card: dict[str, Any] | None,
    inventory: PipelineInventory,
    *,
    file_exists: Callable[[str], bool] = os.path.isfile,
    allowed_roots: Iterable[str] | None = None,
) -> dict[str, Any] | None:
    if not isinstance(card, dict) or not card:
        return card
    if card.get("inventory_uncertain"):
        card["pipeline_checked_at"] = datetime.now().isoformat(timespec="seconds")
        return card
    tmdb_id = _safe_int(card.get("tmdb_id"), 0)
    if not tmdb_id:
        card["pipeline_checked_at"] = datetime.now().isoformat(timespec="seconds")
        return card
    actionable: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []
    state_counts: dict[str, int] = {}
    for raw_gap in card.get("gaps") or []:
        if not isinstance(raw_gap, dict):
            continue
        gap = dict(raw_gap)
        if str(gap.get("missing_kind") or "").strip().lower() == "movie":
            evidence = inventory.classify_movie(
                gap.get("movie_tmdb_id") or gap.get("tmdb_id") or tmdb_id,
                file_exists=file_exists,
            )
        elif bool(gap.get("season_missing")) or _safe_int(gap.get("episode"), 0) <= 0:
            evidence = inventory.classify_season(
                tmdb_id,
                gap.get("season"),
                gap.get("episode_count"),
                file_exists=file_exists,
                allowed_roots=allowed_roots,
            )
        else:
            evidence = inventory.classify_episode(
                tmdb_id,
                gap.get("season"),
                gap.get("episode"),
                file_exists=file_exists,
                allowed_roots=allowed_roots,
            )
        state = str(evidence.get("state") or "pipeline_unknown")
        gap["pipeline_state"] = state
        gap["pipeline_message"] = str(evidence.get("message") or "")
        if evidence.get("path"):
            gap["pipeline_path"] = str(evidence["path"])
        state_counts[state] = state_counts.get(state, 0) + 1
        if state in PENDING_STATES:
            pending.append(gap)
        else:
            actionable.append(gap)
    card = dict(card)
    card["gaps"] = actionable
    card["gap_count"] = len(actionable)
    card["pipeline_pending"] = pending
    card["pipeline_pending_count"] = len(pending)
    card["pipeline_summary"] = state_counts
    card["pipeline_checked_at"] = datetime.now().isoformat(timespec="seconds")
    card["source_missing_count"] = state_counts.get("source_missing", 0)
    if card.get("missing_movies") or any(
        str(gap.get("missing_kind") or "").strip().lower() == "movie"
        for gap in actionable
    ):
        card["missing_movies"] = [
            dict(gap)
            for gap in actionable
            if str(gap.get("missing_kind") or "").strip().lower() == "movie"
        ]
    if not actionable and not pending:
        return None
    return card


def _actionable_count(card: dict[str, Any] | None) -> int:
    if not isinstance(card, dict):
        return 0
    return len(card.get("gaps") or [])


async def _refresh_emby_paths(emby: Any, paths: list[str]) -> bool:
    paths = list(dict.fromkeys(str(path) for path in paths if str(path).strip()))[:200]
    if not paths or not hasattr(emby, "_post"):
        return False
    try:
        response = await emby._post(
            "/Library/Media/Updated",
            {
                "Updates": [
                    {"Path": path, "UpdateType": "Created"}
                    for path in paths
                ]
            },
        )
        return response is not None
    except Exception as error:
        logger.info("[Gaps] 通知 Emby 更新 STRM 失败: %s", type(error).__name__)
        return False


def stale_emby_paths(cards: Iterable[dict[str, Any]]) -> list[str]:
    paths: list[str] = []
    seen: set[str] = set()
    for card in cards:
        if not isinstance(card, dict):
            continue
        for gap in card.get("pipeline_pending") or []:
            if not isinstance(gap, dict) or gap.get("pipeline_state") != "emby_stale":
                continue
            path = str(gap.get("pipeline_path") or "").strip()
            if path and path not in seen:
                seen.add(path)
                paths.append(path)
    return paths


def _safe_media_directory(value: Any) -> str:
    text = str(value or "").strip().replace("\\", "/")
    if not text or "\x00" in text or "\n" in text or "\r" in text:
        return ""
    path = PurePosixPath(text)
    root = PurePosixPath(MEDIA_WRITE_ROOT)
    if (
        not path.is_absolute()
        or ".." in path.parts
        or path.parts[: len(root.parts)] != root.parts
    ):
        return ""
    return str(path)


def _show_root_from_directory(value: Any) -> str:
    directory = _safe_media_directory(value)
    if not directory:
        return ""
    path = PurePosixPath(directory)
    for index, component in enumerate(path.parts):
        if _TMDB_RE.search(component):
            return str(PurePosixPath(*path.parts[: index + 1]))
    return ""


def _repair_filename(row: PipelineRow, season: int, episode: int) -> str:
    name = PurePosixPath(str(row.local_name or "").replace("\\", "/")).name.strip()
    if name.lower().endswith(".strm") and name not in {".strm", "..strm"}:
        return name
    stem = name[:-5] if name.lower().endswith(".strm") else name
    if not stem:
        stem = (
            f"S{season:02d}E{episode:02d}"
            if season > 0 and episode > 0
            else f"Season {season:02d}"
        )
    return stem + ".strm"


def _repair_content(row: PipelineRow, inventory: PipelineInventory) -> str:
    domain = str(inventory.strm_domain or "").rstrip("/")
    pick_code = str(row.pick_code or "").strip()
    source_name = str(row.name or "").strip()
    if not domain.startswith(("http://", "https://")) or not pick_code or not source_name:
        return ""
    if "\n" in source_name or "\r" in source_name or "\x00" in source_name:
        return ""
    suffix = str(row.suffix or "").strip().lstrip(".")
    if not suffix:
        suffix = PurePosixPath(source_name.replace("\\", "/")).suffix.lstrip(".")
    target = f"{domain}/d/{pick_code}"
    if inventory.strm_keep_suffix and suffix:
        target += f".{suffix}"
    if str(inventory.strm_type or "pick_code_name") == "pick_code_name":
        target += f"?/{source_name}"
    return target


_SEASON_DIR_ENTRY_RE = re.compile(
    r"^season[ ._-]*0*(\d{1,4})$",
    re.IGNORECASE,
)
_SHOW_TITLE_NOISE_RE = re.compile(
    r"(?i)\b(?:2160p|1080p|720p|web[ ._-]?dl|webrip|bluray|blu-ray|"
    r"remux|h\.?26[45]|x26[45]|hevc|avc|aac|dts|flac|ddp|hdr|dv|"
    r"10bit|8bit|proper|repack)\b"
)


async def _cached_directory_entries(
    directory: str,
    cache: dict[str, list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    if directory not in cache:
        from . import media_stat

        cache[directory] = await asyncio.to_thread(media_stat.list_directory, directory)
    return cache[directory]


async def _resolve_bulk_repair_directory(
    row: PipelineRow,
    cache: dict[str, list[dict[str, Any]]],
) -> tuple[str, int]:
    source_dir = _safe_media_directory(row.local_path)
    if not source_dir:
        return "", -1
    season = row.season if row.season >= 0 else _season_from_name(row.local_name)
    if _MOVIE_PATH_RE.search(source_dir) and season < 0:
        return source_dir, -1
    if season < 0:
        return "", -1

    source_path = PurePosixPath(source_dir)
    show_root = ""
    for index, component in enumerate(source_path.parts):
        if _TMDB_RE.search(component):
            show_root = str(PurePosixPath(*source_path.parts[: index + 1]))
            break
    if not show_root:
        if _SEASON_DIR_ENTRY_RE.fullmatch(source_path.name):
            return source_dir, season
        return "", season

    roots = [show_root]
    preferred_root = _preferred_cms_show_root(row)
    if preferred_root and preferred_root not in roots:
        roots.insert(0, preferred_root)
    try:
        parent_entries = await _cached_directory_entries(
            str(PurePosixPath(show_root).parent), cache
        )
    except (PermissionError, OSError):
        parent_entries = []
    for entry in parent_entries:
        if str(entry.get("kind") or "") != "directory":
            continue
        name = str(entry.get("name") or "")
        if not _TMDB_RE.search(name):
            continue
        root = str(PurePosixPath(show_root).parent / name)
        if root != show_root:
            roots.append(root)

    candidates: list[tuple[tuple[int, float, int, int, int], str]] = []
    normalized_source = _normalized_show_title(row.name or row.local_name)
    for root in roots[:24]:
        root_entries: list[dict[str, Any]]
        try:
            root_entries = await _cached_directory_entries(root, cache)
        except (PermissionError, OSError):
            if root != show_root:
                continue
            root_entries = []
        season_dir = ""
        for entry in root_entries:
            if str(entry.get("kind") or "") != "directory":
                continue
            name = str(entry.get("name") or "")
            match = _SEASON_DIR_ENTRY_RE.fullmatch(name)
            if match and _safe_int(match.group(1), -1) == season:
                season_dir = str(PurePosixPath(root) / name)
                break
        if not season_dir and root in {show_root, preferred_root}:
            if (
                _SEASON_DIR_ENTRY_RE.fullmatch(source_path.name)
                and _season_from_path(source_dir) == season
            ):
                season_dir = source_dir
            else:
                season_dir = str(PurePosixPath(root) / f"Season {season}")
        if not season_dir:
            continue
        try:
            entries = await _cached_directory_entries(season_dir, cache)
        except (PermissionError, OSError):
            entries = []
        filename = _repair_filename(row, season, row.episode)
        present = int(any(
            str(entry.get("kind") or "") == "strm"
            and str(entry.get("name") or "") == filename
            for entry in entries
        ))
        strm_count = sum(
            1 for entry in entries
            if str(entry.get("kind") or "") == "strm"
        )
        title_score = _show_title_similarity(root, normalized_source)
        preferred_bonus = int(root == preferred_root)
        source_bonus = int(
            season_dir == source_dir or PurePosixPath(show_root) == PurePosixPath(root)
        )
        candidates.append((
            (preferred_bonus, round(title_score, 4), present, strm_count, source_bonus),
            season_dir,
        ))
    if not candidates:
        if _SEASON_DIR_ENTRY_RE.fullmatch(source_path.name):
            return source_dir, season
        return "", season
    candidates.sort(reverse=True)
    return candidates[0][1], season


async def _bulk_repair_directory(
    row: PipelineRow,
    cache: dict[str, list[dict[str, Any]]],
    target_cache: dict[tuple[str, int, str], tuple[str, int]] | None = None,
) -> tuple[str, int]:
    if target_cache is None:
        return await _resolve_bulk_repair_directory(row, cache)
    source_dir = _safe_media_directory(row.local_path)
    season = _season_from_name(row.local_name)
    key = (
        source_dir,
        season,
        _preferred_cms_show_root(row),
    )
    cached = target_cache.get(key)
    if cached is None:
        cached = await _resolve_bulk_repair_directory(row, cache)
        target_cache[key] = cached
    return cached


def _preferred_cms_show_root(row: PipelineRow) -> str:
    full_path = str(row.full_y_path or "").strip().replace("\\", "/")
    if not full_path:
        return ""
    if full_path.startswith("/115/"):
        full_path = "/media" + full_path
    path = PurePosixPath(full_path)
    for index, component in enumerate(path.parts):
        if _TMDB_RE.search(component):
            candidate = str(PurePosixPath(*path.parts[: index + 1]))
            return _safe_media_directory(candidate)
    return ""


def _normalized_show_title(value: Any) -> str:
    text = _TMDB_RE.sub(" ", str(value or ""))
    text = re.sub(r"\(\s*(?:19|20)\d{2}\s*\)", " ", text)
    text = _SHOW_TITLE_NOISE_RE.sub(" ", text)
    return re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "", text.lower())


def _show_title_similarity(show_root: str, normalized_source: str) -> float:
    title = _normalized_show_title(PurePosixPath(show_root).name)
    if not title or not normalized_source:
        return 0.0
    if title in normalized_source:
        return 1.0
    return difflib.SequenceMatcher(None, title, normalized_source).ratio()


async def _localize_updates(
    media_stat: Any,
    updates: list[dict[str, Any]],
) -> tuple[int, int]:
    localized = 0
    failed = 0
    for start in range(0, len(updates), 200):
        batch = updates[start : start + 200]
        result: dict[str, Any] | None = None
        for attempt in range(3):
            try:
                result = await asyncio.to_thread(media_stat.localize_many, batch)
                break
            except (PermissionError, OSError, ValueError):
                if attempt < 2:
                    await asyncio.sleep(0.5 * (attempt + 1))
        if result is not None:
            updated = max(0, _safe_int(result.get("updated"), 0))
            localized += updated
            failed += max(0, len(batch) - updated)
            continue
        for update in batch:
            try:
                result = await asyncio.to_thread(
                    media_stat.localize_many,
                    [update],
                )
                updated = max(0, _safe_int(result.get("updated"), 0))
                localized += updated
                failed += max(0, 1 - updated)
            except (PermissionError, OSError, ValueError):
                failed += 1
    return localized, failed


async def repair_cms_strm_inventory(
    inventory: PipelineInventory | None = None,
    *,
    emby: Any = None,
    max_files: int = 20000,
) -> dict[str, Any]:
    """Rebuild missing STRM files from complete CMS rows.

    This is intentionally independent from an Emby series query.  A slow or
    unavailable Emby index must not prevent already-downloaded 115 resources
    from being materialised on disk.
    """
    if inventory is None:
        inventory = await asyncio.to_thread(load_inventory)
    if not inventory.available:
        return {
            "available": False,
            "written": 0,
            "existing": 0,
            "localized": 0,
            "unresolved": 0,
            "failed": 0,
            "emby_queued": 0,
            "error": inventory.error,
        }

    from . import media_stat

    directory_cache: dict[str, list[dict[str, Any]]] = {}
    target_cache: dict[tuple[str, int, str], tuple[str, int]] = {}
    seen_rows: set[int] = set()
    written_paths: list[str] = []
    touched_paths: list[str] = []
    localize_updates: list[dict[str, Any]] = []
    written = existing = localized = unresolved = failed = 0
    limit = max(0, _safe_int(max_files, 20000))

    for row in sorted(inventory.rows, key=lambda item: item.row_id):
        if row.row_id in seen_rows:
            continue
        seen_rows.add(row.row_id)
        if row.status not in (0, 1) or not str(row.pick_code or "").strip():
            continue
        fast_season = row.season if row.season >= 0 else _season_from_name(row.local_name)
        fast_filename = _repair_filename(row, fast_season, row.episode)
        preferred_root = _preferred_cms_show_root(row)
        fast_dir = (
            str(PurePosixPath(preferred_root) / f"Season {fast_season}")
            if preferred_root and fast_season >= 0
            else _safe_media_directory(row.local_path)
        )
        if fast_dir and fast_filename:
            try:
                fast_entries = await _cached_directory_entries(
                    fast_dir,
                    directory_cache,
                )
            except (PermissionError, OSError):
                fast_entries = []
            fast_present = any(
                str(entry.get("kind") or "") == "strm"
                and str(entry.get("name") or "") == fast_filename
                for entry in fast_entries
            )
            if (
                fast_present
                and not preferred_root
                and _show_title_similarity(
                    _show_root_from_directory(fast_dir),
                    _normalized_show_title(row.name or row.local_name),
                ) < 0.55
            ):
                fast_present = False
            if fast_present:
                existing += 1
                if (
                    row.status == 0
                    or row.local_path != fast_dir
                    or row.local_name != fast_filename
                ):
                    localize_updates.append({
                        "row_id": row.row_id,
                        "local_path": fast_dir,
                        "local_name": fast_filename,
                    })
                    touched_paths.append(str(PurePosixPath(fast_dir) / fast_filename))
                continue
        target_dir, season = await _bulk_repair_directory(
            row,
            directory_cache,
            target_cache,
        )
        if not target_dir:
            unresolved += 1
            continue
        filename = _repair_filename(row, season, row.episode)
        if not filename:
            unresolved += 1
            continue
        target = str(PurePosixPath(target_dir) / filename)
        try:
            entries = await _cached_directory_entries(target_dir, directory_cache)
        except (PermissionError, OSError):
            entries = []
        present = any(
            str(entry.get("kind") or "") == "strm"
            and str(entry.get("name") or "") == filename
            for entry in entries
        )
        if present:
            existing += 1
            if (
                row.status == 0
                or row.local_path != target_dir
                or row.local_name != filename
            ):
                localize_updates.append({
                    "row_id": row.row_id,
                    "local_path": target_dir,
                    "local_name": filename,
                })
                touched_paths.append(target)
            continue
        if written >= limit:
            unresolved += 1
            continue
        content = _repair_content(row, inventory)
        if not content:
            unresolved += 1
            continue
        try:
            write_result = await asyncio.to_thread(media_stat.rebuild, target, content)
        except (PermissionError, OSError, ValueError):
            failed += 1
            continue
        status = str(write_result.get("status") or "")
        if status == "written":
            written += 1
            written_paths.append(target)
            entries.append({"name": filename, "kind": "strm"})
        elif status == "existing":
            existing += 1
            entries.append({"name": filename, "kind": "strm"})
        else:
            failed += 1
            continue
        if (
            row.status == 0
            or row.local_path != target_dir
            or row.local_name != filename
        ):
            localize_updates.append({
                "row_id": row.row_id,
                "local_path": target_dir,
                "local_name": filename,
            })
        if status == "written" or row.local_path != target_dir or row.local_name != filename:
            touched_paths.append(target)

    localized_count, localize_failed = await _localize_updates(
        media_stat,
        localize_updates,
    )
    localized += localized_count
    failed += localize_failed

    emby_queued = 0
    refresh_dirs = list(dict.fromkeys(
        str(PurePosixPath(path).parent)
        for path in [*written_paths, *touched_paths]
    ))
    if emby is not None and refresh_dirs:
        for start in range(0, len(refresh_dirs), 200):
            batch = refresh_dirs[start : start + 200]
            if not await _refresh_emby_paths(emby, batch):
                break
            emby_queued += len(batch)
    return {
        "available": True,
        "written": written,
        "existing": existing,
        "localized": localized,
        "unresolved": unresolved,
        "failed": failed,
        "emby_queued": emby_queued,
        "error": "",
    }


def _rows_for_pending_gap(
    gap: dict[str, Any],
    inventory: PipelineInventory,
) -> list[PipelineRow]:
    tmdb_id = _safe_int(gap.get("_inventory_tmdb_id"), 0)
    if not tmdb_id:
        return []
    season = _safe_int(gap.get("season"), -1)
    episode = _safe_int(gap.get("episode"), 0)
    if bool(gap.get("season_missing")) or episode <= 0:
        episode_map = inventory.by_season.get((tmdb_id, season), {})
        return [
            row
            for rows in episode_map.values()
            for row in rows
            if str(row.pick_code or "").strip()
        ]
    return [
        row
        for row in inventory.by_episode.get((tmdb_id, season, episode), [])
        if str(row.pick_code or "").strip()
    ]


async def _series_season_paths(emby: Any, series_id: str) -> dict[int, str]:
    if not series_id or not hasattr(emby, "_get"):
        return {}
    response = await emby._get(
        f"/Shows/{series_id}/Seasons",
        {"Fields": "IndexNumber,Path"},
    )
    if not isinstance(response, dict):
        return {}
    result: dict[int, str] = {}
    for item in response.get("Items") or []:
        if not isinstance(item, dict):
            continue
        season = _safe_int(item.get("IndexNumber"), -1)
        path = _safe_media_directory(item.get("Path"))
        if season >= 0 and path:
            result[season] = path
    return result


async def _refresh_emby_series(emby: Any, series_id: str) -> bool:
    series_id = str(series_id or "").strip()
    if not series_id or not hasattr(emby, "_post"):
        return False
    try:
        response = await emby._post(
            f"/Items/{quote(series_id, safe='')}/Refresh"
            "?Recursive=true&MetadataRefreshMode=Default"
            "&ImageRefreshMode=Default&ReplaceAllMetadata=false"
            "&ReplaceAllImages=false",
            None,
        )
        return response is not None
    except Exception as error:
        logger.info("[Gaps] 刷新 Emby 剧集失败: %s", type(error).__name__)
        return False


async def repair_pipeline_paths(
    emby: Any,
    card: dict[str, Any] | None,
    series: dict[str, Any],
    inventory: PipelineInventory,
    *,
    max_files: int = 2000,
) -> dict[str, Any]:
    if not isinstance(card, dict):
        return {"attempted": 0, "written": 0, "existing": 0, "failed": 0}
    tmdb_id = _safe_int(card.get("tmdb_id"), 0)
    series_id = str(card.get("series_id") or series.get("Id") or "").strip()
    series_path = _safe_media_directory(series.get("Path"))
    season_paths = await _series_season_paths(emby, series_id)
    candidates: list[tuple[PipelineRow, str, str]] = []
    seen_rows: set[str] = set()
    seen_targets: dict[str, str] = {}
    for raw_gap in card.get("pipeline_pending") or []:
        if not isinstance(raw_gap, dict):
            continue
        state = str(raw_gap.get("pipeline_state") or "")
        if state not in REPAIR_STATES:
            continue
        if str(raw_gap.get("missing_kind") or "").strip().lower() == "movie":
            continue
        gap = dict(raw_gap)
        gap["_inventory_tmdb_id"] = tmdb_id
        season = _safe_int(gap.get("season"), -1)
        episode = _safe_int(gap.get("episode"), 0)
        target_dir = season_paths.get(season, "")
        if not target_dir and series_path and season >= 0:
            target_dir = _safe_media_directory(
                str(PurePosixPath(series_path) / f"Season {season}")
            )
        for row in _rows_for_pending_gap(gap, inventory):
            row_key = str(row.row_id) if row.row_id > 0 else row.file_path
            if not row_key or row_key in seen_rows:
                continue
            seen_rows.add(row_key)
            content = _repair_content(row, inventory)
            if not content:
                continue
            directory = target_dir or _safe_media_directory(row.local_path)
            if not directory:
                continue
            filename = _repair_filename(row, season, episode)
            target = str(PurePosixPath(directory) / filename)
            previous = seen_targets.get(target)
            if previous is not None and previous != content:
                continue
            seen_targets[target] = content
            candidates.append((row, target, content))
            if len(candidates) >= max(0, _safe_int(max_files, 2000)):
                break
        if len(candidates) >= max(0, _safe_int(max_files, 2000)):
            break
    if not candidates:
        return {"attempted": 0, "written": 0, "existing": 0, "failed": 0, "paths": []}
    from . import media_stat

    written = 0
    existing = 0
    failed = 0
    localized = 0
    paths: list[str] = []
    localize_updates: list[dict[str, Any]] = []
    for row, target, content in candidates:
        try:
            write_result = await asyncio.to_thread(media_stat.rebuild, target, content)
        except (PermissionError, OSError, ValueError):
            failed += 1
            continue
        status = str(write_result.get("status") or "")
        if status == "written":
            written += 1
        elif status == "existing":
            existing += 1
        paths.append(target)
        if row.row_id > 0:
            localize_updates.append({
                "row_id": row.row_id,
                "local_path": str(PurePosixPath(target).parent),
                "local_name": PurePosixPath(target).name,
            })
    localized_count, localize_failed = await _localize_updates(
        media_stat,
        localize_updates,
    )
    localized += localized_count
    failed += localize_failed
    if paths:
        await _refresh_emby_paths(emby, paths)
        await _refresh_emby_series(emby, series_id)
    return {
        "attempted": len(candidates),
        "written": written,
        "existing": existing,
        "failed": failed,
        "localized": localized,
        "paths": paths,
    }


async def repair_stale_paths(
    emby: Any,
    cards: Iterable[dict[str, Any]],
    *,
    batch_size: int = 200,
    max_paths: int = 100000,
) -> dict[str, Any]:
    """Ask Emby to ingest verified STRM paths, bounded per scan."""
    paths = stale_emby_paths(cards)
    selected = paths[: max(0, _safe_int(max_paths, 0))]
    if not selected:
        return {"available": 0, "queued": 0, "remaining": 0, "ok": True}
    queued = 0
    ok = True
    size = max(1, _safe_int(batch_size, 200))
    for start in range(0, len(selected), size):
        batch = selected[start : start + size]
        if not await _refresh_emby_paths(emby, batch):
            ok = False
            break
        queued += len(batch)
        await asyncio.sleep(0.2)
    return {
        "available": len(paths),
        "queued": queued,
        "remaining": max(0, len(paths) - queued),
        "ok": ok,
    }


def install() -> bool:
    """Wrap the scanner once, after the Refiner router is importable."""
    from overlay.refiner_engine.routers import gaps

    if getattr(gaps, "_pipeline_consistency_installed", False):
        return True
    original = gaps._scan_series_current

    @functools.wraps(original)
    async def wrapped(emby, series, lib, ignored, *, mp, season_cache, previous=None):
        result = await original(
            emby, series, lib, ignored,
            mp=mp, season_cache=season_cache, previous=previous,
        )
        inventory = await get_inventory()
        allowed_roots = _allowed_roots_for_series(series, lib)
        result = apply_pipeline_evidence(result, inventory, allowed_roots=allowed_roots)
        if not isinstance(result, dict) or result.get("inventory_uncertain"):
            return result
        repair = await repair_pipeline_paths(emby, result, series, inventory)
        repair_summary: dict[str, Any] | None = None
        if repair.get("attempted"):
            repair_summary = {
                key: value for key, value in repair.items() if key != "paths"
            }
            result["pipeline_repair"] = repair_summary
        changed = bool(
            repair.get("written")
            or repair.get("existing")
            or repair.get("localized")
        )
        if (
            not changed
            and season_cache.get(PIPELINE_PEERS_PREFIX + str(lib.get("ItemId") or "")) is None
        ):
            stale_paths = [
                str(gap.get("pipeline_path") or "")
                for gap in result.get("pipeline_pending") or []
                if gap.get("pipeline_state") == "emby_stale"
            ]
            if stale_paths and await _refresh_emby_paths(emby, stale_paths):
                changed = True
        if not changed:
            return result
        await asyncio.sleep(1.0)
        refreshed_inventory = await get_inventory(force=True)
        retry = await original(
            emby, series, lib, ignored,
            mp=mp, season_cache=season_cache, previous=None,
        )
        retry = apply_pipeline_evidence(retry, refreshed_inventory, allowed_roots=allowed_roots)
        retry_count = _actionable_count(retry)
        result_count = _actionable_count(result)
        if retry_count <= result_count:
            result = retry
            if isinstance(result, dict):
                if repair_summary is not None:
                    result["pipeline_repair"] = repair_summary
                result["pipeline_emby_refresh"] = (
                    "updated"
                    if retry_count < result_count
                    else "pending"
                )
        return result

    gaps._scan_series_current = wrapped
    gaps._pipeline_consistency_installed = True
    logger.info("[Gaps] 已启用 CMS/STRM 入库一致性核对")
    return True
