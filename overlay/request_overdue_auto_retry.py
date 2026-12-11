"""Daily HDHive retry bridge for overdue media requests.

The scheduler is intentionally thin:
- it only performs a read-only HDHive preflight search once per request/day;
- when a safe candidate exists, it queues the existing request-auto worker;
- the existing request-auto HDHive submit/reconcile path remains responsible
  for unlock, transfer and library verification.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable

from app.core.config import SYSTEM_DB_PATH
from app.services import request_auto_service as request_auto_module
from app.services.request_event_service import record_request_event


logger = logging.getLogger(__name__)
_PREFIX = "[EP-REQUEST-OVERDUE]"
_SOURCE = "overdue_daily_hdhive"
_RUN_HOUR = 4
_POLL_SECONDS = 15 * 60
_CHECK_KEEP_DAYS = 180
_ACTIVE_AUTO = {"queued", "processing", "mp_subscribed", "hdhive_queued", "waiting_library"}
_ACTIVE_QUICK = {"queued", "processing", "waiting_library", "uncertain"}
_PATCH_PROCESS = "__ep_overdue_hdhive_process__"
_PATCH_MANUAL = "__ep_overdue_hdhive_manual__"


def _json_loads(value: Any) -> dict[str, Any]:
    try:
        data = json.loads(str(value or "{}"))
    except (TypeError, ValueError, json.JSONDecodeError):
        data = {}
    return data if isinstance(data, dict) else {}


def _details_source(job: dict[str, Any]) -> str:
    return str(_json_loads(job.get("details")).get("source") or "").strip()


def _safe_text(value: Any, limit: int = 300) -> str:
    text = " ".join(str(value or "").replace("\r", " ").replace("\n", " ").split())
    if len(text) > limit:
        return text[: max(1, limit - 3)].rstrip() + "..."
    return text


class OverdueRequestScheduler:
    def __init__(
        self,
        *,
        path: str | Path = SYSTEM_DB_PATH,
        service: Any | None = None,
        plugin_getter: Callable[[str], Any] | None = None,
        normalize_episodes: Callable[[Any], str] | None = None,
        now_func: Callable[[], datetime] | None = None,
    ):
        self.path = str(path)
        self.service = service or request_auto_module.request_auto_service
        if plugin_getter is None:
            from app.plugins import get_plugin
            plugin_getter = get_plugin
        self.plugin_getter = plugin_getter
        self.normalize_episodes = normalize_episodes or request_auto_module._normalize_episodes
        self.now_func = now_func or datetime.now
        self.init_db()

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    def init_db(self) -> None:
        conn = self.connect()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS request_overdue_auto_runs (
                    run_date TEXT PRIMARY KEY,
                    status TEXT NOT NULL DEFAULT 'running',
                    started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    finished_at TEXT,
                    scanned INTEGER NOT NULL DEFAULT 0,
                    checked INTEGER NOT NULL DEFAULT 0,
                    no_resource INTEGER NOT NULL DEFAULT 0,
                    filtered INTEGER NOT NULL DEFAULT 0,
                    queued INTEGER NOT NULL DEFAULT 0,
                    skipped INTEGER NOT NULL DEFAULT 0,
                    errors INTEGER NOT NULL DEFAULT 0,
                    message TEXT DEFAULT '',
                    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS request_overdue_auto_checks (
                    tmdb_id INTEGER NOT NULL,
                    season INTEGER NOT NULL DEFAULT 0,
                    check_date TEXT NOT NULL,
                    checked_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    request_status INTEGER NOT NULL DEFAULT 0,
                    result TEXT NOT NULL DEFAULT 'checking',
                    resource_count INTEGER NOT NULL DEFAULT 0,
                    selected_title TEXT DEFAULT '',
                    selected_score INTEGER,
                    auto_job_id INTEGER,
                    message TEXT DEFAULT '',
                    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (tmdb_id, season, check_date)
                );

                CREATE INDEX IF NOT EXISTS idx_request_overdue_auto_checks_recent
                    ON request_overdue_auto_checks(checked_at DESC);
                """
            )
            conn.commit()
        finally:
            conn.close()

    def _claim_run(self, run_date: str) -> bool:
        now = self.now_func()
        stale_before = (now - timedelta(hours=2)).strftime("%Y-%m-%d %H:%M:%S")
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT status, started_at FROM request_overdue_auto_runs WHERE run_date=?",
                (run_date,),
            ).fetchone()
            if row:
                status = str(row["status"] or "")
                if status == "completed":
                    conn.rollback()
                    return False
                if status == "running" and str(row["started_at"] or "") >= stale_before:
                    conn.rollback()
                    return False
                conn.execute(
                    """UPDATE request_overdue_auto_runs
                       SET status='running', started_at=datetime('now','localtime'),
                           finished_at=NULL, message='', updated_at=datetime('now','localtime')
                       WHERE run_date=?""",
                    (run_date,),
                )
            else:
                conn.execute(
                    """INSERT INTO request_overdue_auto_runs
                       (run_date,status,started_at,updated_at)
                       VALUES (?,'running',datetime('now','localtime'),datetime('now','localtime'))""",
                    (run_date,),
                )
            conn.commit()
            return True
        finally:
            conn.close()

    def _finish_run(self, run_date: str, summary: dict[str, int], *, status: str = "completed", message: str = "") -> None:
        conn = self.connect()
        try:
            conn.execute(
                """UPDATE request_overdue_auto_runs
                   SET status=?, finished_at=datetime('now','localtime'),
                       scanned=?, checked=?, no_resource=?, filtered=?, queued=?,
                       skipped=?, errors=?, message=?, updated_at=datetime('now','localtime')
                   WHERE run_date=?""",
                (
                    status,
                    int(summary.get("scanned", 0)),
                    int(summary.get("checked", 0)),
                    int(summary.get("no_resource", 0)),
                    int(summary.get("filtered", 0)),
                    int(summary.get("queued", 0)),
                    int(summary.get("skipped", 0)),
                    int(summary.get("errors", 0)),
                    _safe_text(message, 600),
                    run_date,
                ),
            )
            cutoff = (self.now_func() - timedelta(days=_CHECK_KEEP_DAYS)).strftime("%Y-%m-%d")
            conn.execute("DELETE FROM request_overdue_auto_checks WHERE check_date < ?", (cutoff,))
            conn.execute("DELETE FROM request_overdue_auto_runs WHERE run_date < ?", (cutoff,))
            conn.commit()
        finally:
            conn.close()

    def _candidates(self, limit: int = 200) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            rows = conn.execute(
                """SELECT tmdb_id, season, media_type, title, year, status,
                          request_type, episodes, assignee_id, assignee_name,
                          created_at, updated_at, accepted_at, sla_due_at
                   FROM media_requests
                   WHERE status IN (0,4)
                     AND sla_due_at IS NOT NULL
                     AND datetime(sla_due_at) <= datetime('now','localtime')
                   ORDER BY datetime(sla_due_at) ASC, datetime(created_at) ASC
                   LIMIT ?""",
                (max(1, min(int(limit), 1000)),),
            ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()

    def _is_existing_work_active(self, conn: sqlite3.Connection, tmdb_id: int, season: int) -> tuple[bool, sqlite3.Row | None]:
        latest = conn.execute(
            """SELECT id,status,details FROM request_auto_jobs
               WHERE tmdb_id=? AND season=? ORDER BY id DESC LIMIT 1""",
            (tmdb_id, season),
        ).fetchone()
        if latest and str(latest["status"] or "") in _ACTIVE_AUTO:
            return True, latest
        quick = conn.execute(
            """SELECT 1 FROM request_quick_approvals
               WHERE tmdb_id=? AND season=? AND status IN ('queued','processing','waiting_library','uncertain')
               LIMIT 1""",
            (tmdb_id, season),
        ).fetchone()
        return bool(quick), latest

    def _eligible(self, row: dict[str, Any], settings: dict[str, Any]) -> bool:
        proxy = dict(row)
        proxy["status"] = 0
        try:
            return bool(self.service._eligible(proxy, settings))
        except Exception:
            return False

    def _claim_check(self, row: dict[str, Any], check_date: str) -> bool:
        conn = self.connect()
        try:
            try:
                conn.execute(
                    """INSERT INTO request_overdue_auto_checks
                       (tmdb_id,season,check_date,request_status,result,checked_at,updated_at)
                       VALUES (?,?,?,?, 'checking', datetime('now','localtime'), datetime('now','localtime'))""",
                    (int(row["tmdb_id"]), int(row.get("season") or 0), check_date, int(row.get("status") or 0)),
                )
                conn.commit()
                return True
            except sqlite3.IntegrityError:
                conn.rollback()
                return False
        finally:
            conn.close()

    def _update_check(
        self,
        tmdb_id: int,
        season: int,
        check_date: str,
        *,
        result: str,
        resource_count: int = 0,
        selected_title: str = "",
        selected_score: int | None = None,
        auto_job_id: int | None = None,
        message: str = "",
    ) -> None:
        conn = self.connect()
        try:
            conn.execute(
                """UPDATE request_overdue_auto_checks
                   SET result=?, resource_count=?, selected_title=?, selected_score=?,
                       auto_job_id=?, message=?, updated_at=datetime('now','localtime')
                   WHERE tmdb_id=? AND season=? AND check_date=?""",
                (
                    str(result or "")[:64],
                    max(0, int(resource_count or 0)),
                    _safe_text(selected_title, 500),
                    int(selected_score) if selected_score is not None else None,
                    int(auto_job_id) if auto_job_id else None,
                    _safe_text(message, 800),
                    int(tmdb_id),
                    int(season),
                    check_date,
                ),
            )
            conn.commit()
        finally:
            conn.close()

    @staticmethod
    def _resources(raw: Any) -> tuple[list[dict[str, Any]], str]:
        if not isinstance(raw, dict):
            return [], "影巢搜索返回格式异常"
        if str(raw.get("status") or "").lower() not in {"", "success", "ok"}:
            return [], _safe_text(raw.get("message") or "影巢搜索失败", 300)
        data = raw.get("data")
        if isinstance(data, list):
            resources = data
        elif isinstance(data, dict):
            resources = next(
                (
                    value
                    for key in ("resources", "results", "items", "data")
                    if isinstance((value := data.get(key)), list)
                ),
                [],
            )
        else:
            resources = []
        return [dict(item) for item in resources if isinstance(item, dict)], _safe_text(raw.get("message"), 300)

    def _preflight(self, row: dict[str, Any], settings: dict[str, Any], plugin: Any) -> tuple[dict[str, Any] | None, dict[str, Any], int, str]:
        media_type = "movie" if str(row.get("media_type") or "").lower() == "movie" else "tv"
        raw = plugin._search_by_tmdb(int(row["tmdb_id"]), media_type, page=1, page_size=50)
        resources, message = self._resources(raw)
        job = dict(row)
        job["status"] = 0
        selected, diagnostics = self.service._select_hdhive_resource(resources, job, settings, plugin)
        if not isinstance(diagnostics, dict):
            diagnostics = {}
        return selected if isinstance(selected, dict) else None, diagnostics, len(resources), message

    @staticmethod
    def _selected_score(diagnostics: dict[str, Any], selected: dict[str, Any] | None) -> int | None:
        if not selected:
            return None
        title = str(selected.get("title") or selected.get("name") or "").strip()
        slug = str(selected.get("slug") or "").strip()
        for item in diagnostics.get("candidates") or []:
            if not isinstance(item, dict):
                continue
            if slug and str(item.get("slug") or "").strip() == slug:
                try:
                    return int(item.get("score"))
                except (TypeError, ValueError):
                    return None
            if title and str(item.get("title") or "").strip() == title:
                try:
                    return int(item.get("score"))
                except (TypeError, ValueError):
                    return None
        return None

    def _queue_for_auto(
        self,
        row: dict[str, Any],
        check_date: str,
        selected: dict[str, Any],
        diagnostics: dict[str, Any],
        resource_count: int,
    ) -> tuple[bool, int | None, str]:
        tmdb_id = int(row["tmdb_id"])
        season = int(row.get("season") or 0)
        selected_title = _safe_text(self.service._resource_title(selected), 500)
        score = self._selected_score(diagnostics, selected)
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            current = conn.execute(
                """SELECT tmdb_id,season,media_type,title,year,status,request_type,episodes,
                          assignee_id,assignee_name,sla_due_at
                   FROM media_requests WHERE tmdb_id=? AND season=?""",
                (tmdb_id, season),
            ).fetchone()
            if not current:
                conn.rollback()
                return False, None, "工单已不存在"
            current = dict(current)
            status = int(current.get("status") or 0)
            if status not in (0, 4):
                conn.rollback()
                return False, None, "工单状态已变化"
            if not current.get("sla_due_at") or not conn.execute(
                "SELECT datetime(?) <= datetime('now','localtime')", (current["sla_due_at"],)
            ).fetchone()[0]:
                conn.rollback()
                return False, None, "工单已不再超时"
            if status == 4 and (
                str(current.get("assignee_id") or "").strip()
                or str(current.get("assignee_name") or "").strip()
            ):
                conn.rollback()
                return False, None, "工单已分配负责人"
            active, latest = self._is_existing_work_active(conn, tmdb_id, season)
            if active:
                conn.rollback()
                return False, None, "已有自动接单或转存任务"

            details = {
                "source": _SOURCE,
                "current_stage": "超时工单每日重试，等待影巢自动接单",
                "daily_check_date": check_date,
                "original_request_status": status,
                "preflight_resource_title": selected_title,
                "preflight_resource_count": int(resource_count),
                "preflight_selected_score": score,
            }
            now = time.time()

            if status == 4:
                changed = conn.execute(
                    """UPDATE media_requests
                       SET status=0, assignee_id='', assignee_name='',
                           updated_at=datetime('now','localtime')
                       WHERE tmdb_id=? AND season=? AND status=4
                         AND COALESCE(assignee_id,'')='' AND COALESCE(assignee_name,'')=''""",
                    (tmdb_id, season),
                )
                if changed.rowcount != 1:
                    conn.rollback()
                    return False, None, "工单已被管理员接管"

            if latest and str(latest["status"] or "") == "manual_required":
                job_id = int(latest["id"])
                conn.execute(
                    """UPDATE request_auto_jobs
                       SET status='queued', provider='', selected_slug='', selected_title='',
                           selected_score=NULL, attempts=0, available_at=?, started_at=0,
                           finished_at=0, lease_until=0, details=?, error_message='',
                           updated_at=datetime('now','localtime')
                       WHERE id=? AND status='manual_required'""",
                    (now, json.dumps(details, ensure_ascii=False), job_id),
                )
            else:
                dedupe_key = self.service._dedupe_key(current)
                episodes = self.normalize_episodes(current.get("episodes"))
                cursor = conn.execute(
                    """INSERT INTO request_auto_jobs
                       (dedupe_key,tmdb_id,season,media_type,title,year,request_type,episodes,
                        status,available_at,details)
                       VALUES (?,?,?,?,?,?,?,?, 'queued', ?, ?)""",
                    (
                        dedupe_key,
                        tmdb_id,
                        season,
                        str(current.get("media_type") or ""),
                        str(current.get("title") or ""),
                        str(current.get("year") or ""),
                        str(current.get("request_type") or "new"),
                        episodes,
                        now,
                        json.dumps(details, ensure_ascii=False),
                    ),
                )
                job_id = int(cursor.lastrowid)

            record_request_event(
                tmdb_id,
                season,
                "overdue_daily_auto_queued",
                from_status=status,
                to_status=0,
                source=_SOURCE,
                message="超时工单每日影巢预检命中资源，已交由自动接单处理",
                details={
                    "check_date": check_date,
                    "auto_job_id": job_id,
                    "resource_count": int(resource_count),
                    "selected_title": selected_title,
                    "selected_score": score,
                },
                conn=conn,
            )
            conn.execute(
                """UPDATE request_overdue_auto_checks
                   SET result='queued', resource_count=?, selected_title=?,
                       selected_score=?, auto_job_id=?, message=?,
                       updated_at=datetime('now','localtime')
                   WHERE tmdb_id=? AND season=? AND check_date=?""",
                (
                    int(resource_count),
                    selected_title,
                    score,
                    job_id,
                    "发现符合规则的影巢资源，已交由自动接单",
                    tmdb_id,
                    season,
                    check_date,
                ),
            )
            conn.commit()
        except sqlite3.IntegrityError:
            conn.rollback()
            return False, None, "并发任务已存在"
        finally:
            conn.close()

        try:
            self.service._wake_event.set()
        except Exception:
            pass
        return True, job_id, "已交由自动接单"

    def _check_one(self, row: dict[str, Any], check_date: str, settings: dict[str, Any], plugin: Any) -> str:
        tmdb_id = int(row["tmdb_id"])
        season = int(row.get("season") or 0)

        if int(row.get("status") or 0) == 4 and (
            str(row.get("assignee_id") or "").strip()
            or str(row.get("assignee_name") or "").strip()
        ):
            return "skipped"
        if not self._eligible(row, settings):
            return "skipped"

        conn = self.connect()
        try:
            active, _ = self._is_existing_work_active(conn, tmdb_id, season)
        finally:
            conn.close()
        if active:
            return "skipped"
        if not self._claim_check(row, check_date):
            return "skipped"

        try:
            selected, diagnostics, resource_count, search_message = self._preflight(row, settings, plugin)
            if not selected:
                candidate_count = int(diagnostics.get("candidate_count") or 0)
                result = "filtered" if resource_count > 0 else "no_resource"
                message = (
                    f"影巢返回 {resource_count} 条资源，但无符合自动接单规则的安全候选"
                    if resource_count > 0
                    else (search_message or "影巢暂无资源")
                )
                self._update_check(
                    tmdb_id,
                    season,
                    check_date,
                    result=result,
                    resource_count=resource_count,
                    message=message,
                )
                return result

            queued, job_id, message = self._queue_for_auto(
                row,
                check_date,
                selected,
                diagnostics,
                resource_count,
            )
            if queued:
                return "queued"
            self._update_check(
                tmdb_id,
                season,
                check_date,
                result="skipped",
                resource_count=resource_count,
                selected_title=self.service._resource_title(selected),
                selected_score=self._selected_score(diagnostics, selected),
                message=message,
            )
            return "skipped"
        except Exception as exc:
            logger.warning(
                "%s check_failed tmdb=%s season=%s error=%s",
                _PREFIX,
                tmdb_id,
                season,
                type(exc).__name__,
            )
            self._update_check(
                tmdb_id,
                season,
                check_date,
                result="error",
                message=f"影巢搜索异常: {type(exc).__name__}",
            )
            return "error"

    def run_once(self, *, force: bool = False, run_date: str | None = None) -> dict[str, Any]:
        now = self.now_func()
        check_date = run_date or now.strftime("%Y-%m-%d")
        if not force and now.hour < _RUN_HOUR:
            return {"status": "not_due", "run_date": check_date}

        settings = self.service.get_settings()
        if not bool(settings.get("enabled")):
            return {"status": "auto_disabled", "run_date": check_date}

        plugin = self.plugin_getter("hdhive")
        if plugin is None or getattr(plugin, "enabled", None) is False:
            return {"status": "hdhive_unavailable", "run_date": check_date}
        available = getattr(plugin, "is_available", None)
        if not callable(available) or not bool(available()):
            return {"status": "hdhive_unavailable", "run_date": check_date}

        if not self._claim_run(check_date):
            return {"status": "already_run", "run_date": check_date}

        summary = {
            "scanned": 0,
            "checked": 0,
            "no_resource": 0,
            "filtered": 0,
            "queued": 0,
            "skipped": 0,
            "errors": 0,
        }
        try:
            rows = self._candidates()
            summary["scanned"] = len(rows)
            for row in rows:
                result = self._check_one(row, check_date, settings, plugin)
                if result == "skipped":
                    summary["skipped"] += 1
                    continue
                summary["checked"] += 1
                if result == "no_resource":
                    summary["no_resource"] += 1
                elif result == "filtered":
                    summary["filtered"] += 1
                elif result == "queued":
                    summary["queued"] += 1
                elif result == "error":
                    summary["errors"] += 1
            self._finish_run(check_date, summary)
            logger.info(
                "%s daily_complete date=%s scanned=%d checked=%d no_resource=%d "
                "filtered=%d queued=%d skipped=%d errors=%d",
                _PREFIX,
                check_date,
                summary["scanned"],
                summary["checked"],
                summary["no_resource"],
                summary["filtered"],
                summary["queued"],
                summary["skipped"],
                summary["errors"],
            )
            return {"status": "completed", "run_date": check_date, **summary}
        except Exception as exc:
            self._finish_run(
                check_date,
                summary,
                status="error",
                message=f"{type(exc).__name__}: {_safe_text(exc, 400)}",
            )
            logger.exception("%s daily_run_failed date=%s", _PREFIX, check_date)
            return {"status": "error", "run_date": check_date, "error": type(exc).__name__, **summary}


def _install_request_auto_patches(path: str | Path = SYSTEM_DB_PATH) -> None:
    cls = request_auto_module.RequestAutoService

    current_process = getattr(cls, "_process_job")
    if not getattr(current_process, _PATCH_PROCESS, False):
        def process_job(self, job: dict[str, Any], settings: dict[str, Any]):
            if _details_source(job) == _SOURCE:
                scoped = dict(settings or {})
                scoped["provider_mode"] = "hdhive_only"
                return current_process(self, job, scoped)
            return current_process(self, job, settings)

        setattr(process_job, _PATCH_PROCESS, True)
        process_job.__wrapped__ = current_process
        cls._process_job = process_job

    current_manual = getattr(cls, "_mark_manual_required")
    if not getattr(current_manual, _PATCH_MANUAL, False):
        def mark_manual_required(
            self,
            job: dict[str, Any],
            message: str,
            *,
            expected: tuple[str, ...] = ("processing",),
        ):
            result = current_manual(self, job, message, expected=expected)
            details = _json_loads(job.get("details"))
            if str(details.get("source") or "") != _SOURCE:
                return result
            if int(details.get("original_request_status") or 0) != 4:
                return result
            tmdb_id = int(job.get("tmdb_id") or 0)
            season = int(job.get("season") or 0)
            check_date = str(details.get("daily_check_date") or "")
            conn = sqlite3.connect(str(path), timeout=30)
            conn.row_factory = sqlite3.Row
            try:
                conn.execute("BEGIN IMMEDIATE")
                changed = conn.execute(
                    """UPDATE media_requests
                       SET status=4, updated_at=datetime('now','localtime')
                       WHERE tmdb_id=? AND season=? AND status=0""",
                    (tmdb_id, season),
                )
                if changed.rowcount:
                    record_request_event(
                        tmdb_id,
                        season,
                        "overdue_daily_auto_manual_required",
                        from_status=0,
                        to_status=4,
                        source=_SOURCE,
                        message="超时工单本次自动接单未完成，已恢复为手动接单状态",
                        details={"auto_job_id": int(job.get("id") or 0), "reason": _safe_text(message, 500)},
                        conn=conn,
                    )
                if check_date:
                    conn.execute(
                        """UPDATE request_overdue_auto_checks
                           SET result='manual_required', message=?,
                               updated_at=datetime('now','localtime')
                           WHERE tmdb_id=? AND season=? AND check_date=?""",
                        (_safe_text(message, 800), tmdb_id, season, check_date),
                    )
                conn.commit()
            finally:
                conn.close()
            return result

        setattr(mark_manual_required, _PATCH_MANUAL, True)
        mark_manual_required.__wrapped__ = current_manual
        cls._mark_manual_required = mark_manual_required


async def _scheduler_loop(scheduler: OverdueRequestScheduler) -> None:
    await asyncio.sleep(20)
    while True:
        try:
            result = await asyncio.to_thread(scheduler.run_once)
            status = str(result.get("status") or "")
            if status not in {"already_run", "not_due"}:
                logger.info("%s scheduler_status=%s", _PREFIX, status)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("%s scheduler_loop_error", _PREFIX)
        await asyncio.sleep(_POLL_SECONDS)


def install_request_overdue_auto_retry(app: Any) -> bool:
    if getattr(app.state, "ep_request_overdue_auto_retry", False):
        return True

    _install_request_auto_patches(SYSTEM_DB_PATH)
    scheduler = OverdueRequestScheduler(path=SYSTEM_DB_PATH)
    task: asyncio.Task | None = None

    def start() -> None:
        nonlocal task
        if task is None or task.done():
            task = asyncio.create_task(_scheduler_loop(scheduler), name="request-overdue-auto-retry")

    async def stop() -> None:
        nonlocal task
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            task = None

    app.add_event_handler("startup", start)
    app.add_event_handler("shutdown", stop)
    app.state.ep_request_overdue_auto_retry = True
    app.state.request_overdue_auto_scheduler = scheduler
    logger.info("%s installed run_hour=%02d:00 poll=%ss", _PREFIX, _RUN_HOUR, _POLL_SECONDS)
    return True


__all__ = [
    "OverdueRequestScheduler",
    "install_request_overdue_auto_retry",
]
