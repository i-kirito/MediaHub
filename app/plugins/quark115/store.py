"""SQLite job store for quark115 (plugin data volume)."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid


class JobStore:
    def __init__(self, path: str, recover_running: bool = True):
        self.path = path
        self._recover_running = bool(recover_running)
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self._lock = threading.RLock()
        self._init()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        return conn

    def _init(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                create table if not exists jobs (
                    id text primary key,
                    created_at real not null,
                    updated_at real not null,
                    status text not null,
                    series_id text not null,
                    series_name text not null,
                    share_url text not null,
                    passcode text not null default '',
                    total integer not null default 0,
                    done integer not null default 0,
                    failed integer not null default 0,
                    error text not null default '',
                    payload text not null default '{}',
                    cancel_requested integer not null default 0
                );
                create table if not exists items (
                    job_id text not null,
                    idx integer not null,
                    fid text not null,
                    fid_token text not null default '',
                    src_name text not null,
                    size integer not null default 0,
                    season integer not null,
                    episode integer not null,
                    dst text not null default '',
                    status text not null default 'pending',
                    stage text not null default '',
                    bytes_done integer not null default 0,
                    error text not null default '',
                    fid115 text not null default '',
                    pick_code text not null default '',
                    strm_path text not null default '',
                    updated_at real not null default 0,
                    primary key (job_id, idx)
                );
                """
            )
            if self._recover_running:
                conn.execute(
                    "update jobs set status='queued', updated_at=? where status='running'",
                    (time.time(),),
                )
            conn.commit()

    def create(self, *, series_id: str, series_name: str, share_url: str, passcode: str,
               items: list[dict], payload: dict | None = None) -> str:
        job_id = uuid.uuid4().hex
        now = time.time()
        payload_json = json.dumps(payload or {}, ensure_ascii=False)
        with self._lock, self._connect() as conn:
            conn.execute(
                "insert into jobs (id,created_at,updated_at,status,series_id,series_name,"
                "share_url,passcode,total,payload) values (?,?,?,?,?,?,?,?,?,?)",
                (job_id, now, now, "queued", series_id, series_name, share_url, passcode,
                 len(items), payload_json),
            )
            for index, item in enumerate(items):
                conn.execute(
                    "insert into items (job_id,idx,fid,fid_token,src_name,size,season,episode,"
                    "dst,updated_at) values (?,?,?,?,?,?,?,?,?,?)",
                    (job_id, index, str(item["fid"]), str(item.get("fid_token") or ""),
                     str(item["name"]), int(item.get("size") or 0), int(item["season"]),
                     int(item["episode"]), str(item.get("dst") or ""), now),
                )
            conn.commit()
        return job_id

    def next_queued(self) -> dict | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "select * from jobs where status='queued' order by created_at limit 1"
            ).fetchone()
        if not row:
            return None
        return dict(row)

    def get(self, job_id: str, detail: bool = False) -> dict | None:
        with self._lock, self._connect() as conn:
            row = conn.execute("select * from jobs where id=?", (job_id,)).fetchone()
            if not row:
                return None
            job = dict(row)
            if detail:
                items = conn.execute(
                    "select * from items where job_id=? order by idx", (job_id,)
                ).fetchall()
                job["items"] = [dict(item) for item in items]
        return job

    def list(self, limit: int = 20) -> list[dict]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "select id,created_at,updated_at,status,series_id,series_name,total,done,"
                "failed,error from jobs order by created_at desc limit ?",
                (max(1, min(100, int(limit or 20))),),
            ).fetchall()
        return [dict(row) for row in rows]

    def update_job(self, job_id: str, **fields) -> None:
        if not fields:
            return
        fields["updated_at"] = time.time()
        columns = ", ".join(f"{key}=?" for key in fields)
        with self._lock, self._connect() as conn:
            conn.execute(f"update jobs set {columns} where id=?", [*fields.values(), job_id])
            conn.commit()

    def update_item(self, job_id: str, idx: int, **fields) -> None:
        if not fields:
            return
        fields["updated_at"] = time.time()
        columns = ", ".join(f"{key}=?" for key in fields)
        with self._lock, self._connect() as conn:
            conn.execute(
                f"update items set {columns} where job_id=? and idx=?",
                [*fields.values(), job_id, idx],
            )
            conn.commit()

    def request_cancel(self, job_id: str) -> None:
        self.update_job(job_id, cancel_requested=1)

    def cancel_requested(self, job_id: str) -> bool:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "select cancel_requested from jobs where id=?", (job_id,)
            ).fetchone()
        return bool(row and row[0])

    def pending_items(self, job_id: str) -> list[dict]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "select * from items where job_id=? and status!='done' order by idx",
                (job_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def reset_failed(self, job_id: str) -> int:
        now = time.time()
        with self._lock, self._connect() as conn:
            cursor = conn.execute(
                "update items set status='pending', stage='', error='', bytes_done=0, updated_at=? "
                "where job_id=? and status in ('failed','canceled')",
                (now, job_id),
            )
            conn.execute(
                "update jobs set status='queued', cancel_requested=0, error='', updated_at=? where id=?",
                (now, job_id),
            )
            conn.commit()
        return int(cursor.rowcount or 0)

    def counts(self, job_id: str) -> tuple[int, int]:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "select sum(case when status='done' then 1 else 0 end),"
                " sum(case when status='failed' then 1 else 0 end) "
                "from items where job_id=?",
                (job_id,),
            ).fetchone()
        return int(row[0] or 0), int(row[1] or 0)

