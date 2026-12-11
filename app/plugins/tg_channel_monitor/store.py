"""SQLite state for tg_channel_monitor (cursors, fingerprints, decisions)."""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time


class MonitorStore:
    def __init__(self, path: str):
        self.path = str(path)
        os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
        self._lock = threading.RLock()
        self._init()

    def _connect(self):
        conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        return conn

    def _init(self):
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                create table if not exists channels (
                    name text primary key,
                    url text not null,
                    enabled integer not null default 1,
                    last_message_id integer not null default 0,
                    last_seen_message_id integer not null default 0,
                    last_scan_at real not null default 0,
                    last_status text not null default '',
                    last_error text not null default '',
                    scanned_total integer not null default 0,
                    parsed_total integer not null default 0,
                    matched_total integer not null default 0,
                    next_scan_at real not null default 0,
                    failures integer not null default 0
                );
                create table if not exists messages (
                    channel text not null,
                    message_id integer not null,
                    fingerprint text not null,
                    title text not null default '',
                    year text not null default '',
                    media_type text not null default '',
                    tmdb_id text not null default '',
                    share_url text not null default '',
                    code text not null default '',
                    link_type text not null default '',
                    status text not null default 'observed',
                    reason_code text not null default '',
                    reason text not null default '',
                    match_kind text not null default '',
                    target_label text not null default '',
                    seasons text not null default '[]',
                    episodes text not null default '[]',
                    job_ref text not null default '',
                    payload text not null default '{}',
                    created_at real not null,
                    updated_at real not null,
                    primary key (channel, message_id, fingerprint)
                );
                create index if not exists messages_status on messages(status, updated_at);
                create table if not exists movie_jobs (
                    id integer primary key autoincrement,
                    tmdb_id text not null, title text not null default '', year text not null default '',
                    original_language text not null default '', genres text not null default '[]',
                    share_code text not null, receive_code text not null default '',
                    media_type text not null default 'movie', mode text not null default 'new',
                    season integer not null default 0, episode_count integer not null default 0,
                    wash_reason text not null default '', replace_json text not null default '[]',
                    status text not null default 'queued', message text not null default '',
                    attempts integer not null default 0, created_at real not null, updated_at real not null
                );
                create table if not exists meta (key text primary key, value text not null);
                """
            )
            columns = {row[1] for row in conn.execute("pragma table_info(channels)")}
            if 'last_seen_message_id' not in columns:
                conn.execute("alter table channels add column last_seen_message_id integer not null default 0")
            job_columns = {row[1] for row in conn.execute("pragma table_info(movie_jobs)")}
            for name, ddl in (
                    ('media_type', "text not null default 'movie'"),
                    ('mode', "text not null default 'new'"),
                    ('season', "integer not null default 0"),
                    ('episode_count', "integer not null default 0"),
                    ('wash_reason', "text not null default ''"),
                    ('replace_json', "text not null default '[]'")):
                if name not in job_columns:
                    conn.execute(f"alter table movie_jobs add column {name} {ddl}")
            conn.commit()

    def ensure_channel(self, name: str, url: str):
        with self._lock, self._connect() as conn:
            conn.execute(
                "insert into channels(name,url) values(?,?) "
                "on conflict(name) do update set url=excluded.url",
                (name, url),
            )
            conn.commit()

    def channels(self) -> list[dict]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("select * from channels order by name").fetchall()
        return [dict(row) for row in rows]

    def channel(self, name: str) -> dict | None:
        with self._lock, self._connect() as conn:
            row = conn.execute("select * from channels where name=?", (name,)).fetchone()
        return dict(row) if row else None

    def channel_result(self, name: str, *, last_message_id=None, last_seen_message_id=None, status='', error='',
                       scanned=0, parsed=0, matched=0, next_scan_at=0, failures=0):
        fields = ["last_scan_at=?", "last_status=?", "last_error=?", "scanned_total=scanned_total+?",
                  "parsed_total=parsed_total+?", "matched_total=matched_total+?", "next_scan_at=?",
                  "failures=?"]
        values = [time.time(), status, str(error or '')[:500], int(scanned), int(parsed),
                  int(matched), float(next_scan_at or 0), int(failures)]
        if last_message_id is not None:
            fields.append("last_message_id=max(last_message_id, ?)")
            values.append(int(last_message_id))
        if last_seen_message_id is not None:
            fields.append("last_seen_message_id=max(last_seen_message_id, ?)")
            values.append(int(last_seen_message_id))
        values.append(name)
        with self._lock, self._connect() as conn:
            conn.execute(f"update channels set {','.join(fields)} where name=?", values)
            conn.commit()

    def seen(self, channel: str, message_id: int, fingerprint: str) -> bool:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "select 1 from messages where channel=? and message_id=? and fingerprint=?",
                (channel, int(message_id), fingerprint),
            ).fetchone()
        return bool(row)

    def add_message(self, channel: str, message_id: int, fingerprint: str, payload: dict,
                    *, status='observed', reason_code='', reason='', title='', year='',
                    media_type='', tmdb_id='', share_url='', code='', link_type='',
                    match_kind='', target_label='', seasons=None, episodes=None) -> bool:
        now = time.time()
        with self._lock, self._connect() as conn:
            cursor = conn.execute(
                "insert or ignore into messages(channel,message_id,fingerprint,title,year,media_type,"
                "tmdb_id,share_url,code,link_type,status,reason_code,reason,match_kind,target_label,"
                "seasons,episodes,payload,created_at,updated_at) "
                "values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (channel, int(message_id), fingerprint, str(title)[:300], str(year)[:8],
                 str(media_type)[:12], str(tmdb_id)[:24], str(share_url)[:800], str(code)[:32],
                 str(link_type)[:16], status, reason_code, str(reason)[:300], match_kind,
                 str(target_label)[:300], json.dumps(sorted(seasons or [])),
                 json.dumps(sorted(episodes or [])), json.dumps(payload, ensure_ascii=False)[:20000],
                 now, now),
            )
            conn.commit()
        return bool(cursor.rowcount)

    def update_message(self, channel: str, message_id: int, fingerprint: str, **fields):
        allowed = {'status', 'reason_code', 'reason', 'match_kind', 'target_label', 'seasons',
                   'episodes', 'job_ref', 'payload', 'tmdb_id', 'media_type'}
        clean = {k: v for k, v in fields.items() if k in allowed}
        if not clean:
            return
        if 'seasons' in clean:
            clean['seasons'] = json.dumps(sorted(clean['seasons'] or []))
        if 'episodes' in clean:
            clean['episodes'] = json.dumps(sorted(clean['episodes'] or []))
        if 'payload' in clean:
            clean['payload'] = json.dumps(clean['payload'], ensure_ascii=False)[:20000]
        clean['updated_at'] = time.time()
        with self._lock, self._connect() as conn:
            conn.execute(
                f"update messages set {','.join(k + '=?' for k in clean)} "
                "where channel=? and message_id=? and fingerprint=?",
                [*clean.values(), channel, int(message_id), fingerprint],
            )
            conn.commit()

    def records(self, status: str = '', limit: int = 100) -> list[dict]:
        limit = max(1, min(500, int(limit or 100)))
        where, args = "", []
        if status in {'matched', 'skip', 'queued', 'done', 'failed', 'observed', 'dry_run'}:
            where, args = " where status=?", [status]
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "select rowid as _rid,* from messages" + where + " order by message_id desc, updated_at desc limit ?",
                [*args, limit],
            ).fetchall()
        return [self._public(row) for row in rows]

    def get_record(self, record_id: int) -> dict | None:
        with self._lock, self._connect() as conn:
            row = conn.execute("select rowid as _rid,* from messages where rowid=?", (int(record_id),)).fetchone()
        return self._public(row) if row else None

    def record_by_key(self, channel: str, message_id: int, fingerprint: str) -> dict | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "select rowid as _rid,* from messages where channel=? and message_id=? and fingerprint=?",
                (channel, int(message_id), fingerprint),
            ).fetchone()
        return self._public(row) if row else None

    def summary(self) -> dict:
        with self._lock, self._connect() as conn:
            total = conn.execute("select count(*) from messages").fetchone()[0]
            by_status = {row[0]: row[1] for row in conn.execute(
                "select status,count(*) from messages group by status")}
            channels = conn.execute(
                "select count(*),sum(case when enabled=1 then 1 else 0 end) from channels").fetchone()
            recent = conn.execute(
                "select count(*) from messages where updated_at>?", (time.time() - 86400,)
            ).fetchone()[0]
        return {'messages': int(total), 'by_status': by_status,
                'channels': int(channels[0] or 0), 'channels_enabled': int(channels[1] or 0),
                'last_24h': int(recent)}

    def prune(self, keep: int = 6000):
        with self._lock, self._connect() as conn:
            conn.execute(
                "delete from messages where rowid not in (select rowid from messages order by updated_at desc limit ?)",
                (max(1000, int(keep)),),
            )
            conn.commit()

    def enqueue_movie(self, data: dict) -> int:
        now = time.time()
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "select id from movie_jobs where tmdb_id=? and share_code=? and status in ('queued','running','done')",
                (str(data['tmdb_id']), str(data['share_code'])),
            ).fetchone()
            if row:
                return int(row[0])
            cursor = conn.execute(
                "insert into movie_jobs(tmdb_id,title,year,original_language,genres,share_code,"
                "receive_code,media_type,mode,season,episode_count,wash_reason,replace_json,"
                "created_at,updated_at) values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (str(data['tmdb_id']), str(data.get('title') or ''), str(data.get('year') or ''),
                 str(data.get('original_language') or ''),
                 json.dumps(data.get('genres') or [], ensure_ascii=False),
                 str(data['share_code']), str(data.get('receive_code') or ''),
                 str(data.get('media_type') or 'movie'), str(data.get('mode') or 'new'),
                 int(data.get('season') or 0), int(data.get('episode_count') or 0),
                 str(data.get('wash_reason') or ''),
                 json.dumps(data.get('replace_json') or [], ensure_ascii=False), now, now),
            )
            conn.commit()
            return int(cursor.lastrowid)

    def next_movie_job(self) -> dict | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "select * from movie_jobs where status='queued' order by id limit 1"
            ).fetchone()
        return dict(row) if row else None

    def movie_job(self, job_id: int) -> dict | None:
        with self._lock, self._connect() as conn:
            row = conn.execute("select * from movie_jobs where id=?", (int(job_id),)).fetchone()
        return dict(row) if row else None

    def update_movie_job(self, job_id: int, **fields):
        allowed = {'status', 'message', 'attempts', 'mode', 'wash_reason', 'replace_json'}
        clean = {k: v for k, v in fields.items() if k in allowed}
        if not clean:
            return
        clean['updated_at'] = time.time()
        with self._lock, self._connect() as conn:
            conn.execute(
                f"update movie_jobs set {','.join(k + '=?' for k in clean)} where id=?",
                [*clean.values(), int(job_id)],
            )
            conn.commit()

    def set_meta(self, key: str, value):
        with self._lock, self._connect() as conn:
            conn.execute("insert into meta(key,value) values(?,?) "
                         "on conflict(key) do update set value=excluded.value",
                         (key, json.dumps(value, ensure_ascii=False)))
            conn.commit()

    def get_meta(self, key: str, default=None):
        with self._lock, self._connect() as conn:
            row = conn.execute("select value from meta where key=?", (key,)).fetchone()
        if not row:
            return default
        try:
            return json.loads(row[0])
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _public(row) -> dict:
        data = dict(row)
        data['id'] = data.pop('_rid', None)
        for key in ('seasons', 'episodes', 'payload'):
            try:
                data[key] = json.loads(data.get(key) or ('{}' if key == 'payload' else '[]'))
            except (TypeError, ValueError):
                data[key] = {} if key == 'payload' else []
        return data
