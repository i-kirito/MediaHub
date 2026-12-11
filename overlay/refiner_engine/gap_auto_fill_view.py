"""Read-only current-gap projection of saved auto-fill jobs.

Saved searches and transfer history are evidence, never proof of a current gap
or a currently available share. This module never updates or schedules jobs.
"""
from copy import deepcopy


def _key(item):
    return str(item.get("series_id") or ""), int(item.get("season_number") or 0)


def _same_media(left, right):
    for field in ("tmdb_id", "imdb_id"):
        a, b = str(left.get(field) or "").lower(), str(right.get(field) or "").lower()
        if a not in ("", "0") and b not in ("", "0") and a != b:
            return False
    return True


def project_jobs(inputs, saved_jobs, *, cache_available, complete, uncertain_ids=()):
    """Return present targets plus explicitly separated historical/unknown rows."""
    saved = {_key(job): deepcopy(job) for job in saved_jobs}
    used = set()
    view = []
    uncertain_ids = set(uncertain_ids)
    for target in inputs if cache_available else []:
        key = _key(target)
        previous = saved.get(key)
        if previous and not _same_media(target, previous):
            previous = None
        if previous:
            used.add(key)
        job = {**(previous or {}), **deepcopy(target)}
        job.setdefault("enabled", False)
        job.setdefault("status", "disabled")
        job.setdefault("last_results", [])
        job.setdefault("last_resource_title", "")
        job.setdefault("last_message", "尚未登记自动任务，尚未搜索")
        job["registered"] = previous is not None
        job["view_state"] = "unverified" if key[0] in uncertain_ids else "current"
        job["view_message"] = "库存读取不完整，当前缺口待确认" if key[0] in uncertain_ids else ""
        view.append(job)
    for key, job in saved.items():
        if key in used:
            continue
        job["registered"] = True
        job["view_state"] = "history" if cache_available and complete else "unverified"
        job["view_message"] = (
            "最新缺失缓存已不再将此条目列为可补缺口；保留历史记录"
            if job["view_state"] == "history"
            else "缺失缓存不可用或扫描不完整，当前缺口待确认"
        )
        view.append(job)
    return view
