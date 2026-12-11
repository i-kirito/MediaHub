"""Durable, bounded administrator batches using the existing per-item job worker."""
import json
import re
import uuid

from .scrape_history import AuditError, History, ID_RE, FIELDS, RETRY_WINDOW, STATES, compact

ACTIVE = ('queued', 'sending', 'waiting')
CHECK_BATCH = 50
MAX_ACTIVE_JOBS = 20


class BulkHistory(History):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        with self.db() as c:
            c.executescript('''
            CREATE TABLE IF NOT EXISTS bulk_runs (
              id TEXT PRIMARY KEY, server TEXT NOT NULL, action TEXT NOT NULL,
              filters TEXT NOT NULL, max_rowid INTEGER NOT NULL, matched INTEGER NOT NULL,
              total INTEGER NOT NULL, state TEXT NOT NULL, created REAL NOT NULL,
              updated REAL NOT NULL, error TEXT NOT NULL DEFAULT '');
            CREATE UNIQUE INDEX IF NOT EXISTS bulk_one_active ON bulk_runs(server)
              WHERE state IN ('running','cancelling');
            CREATE TABLE IF NOT EXISTS bulk_items (
              run_id TEXT NOT NULL, key TEXT NOT NULL, position INTEGER NOT NULL,
              state TEXT NOT NULL DEFAULT 'pending', attempt INTEGER NOT NULL DEFAULT 0,
              detail TEXT NOT NULL DEFAULT '', PRIMARY KEY(run_id,key));
            CREATE INDEX IF NOT EXISTS bulk_work ON bulk_items(run_id,state,position);
            ''')

    def _where(self, filters, max_rowid):
        library, state, query = (filters.get(k, '') for k in ('library', 'state', 'q'))
        if state and state not in STATES:
            raise AuditError('无效的状态筛选')
        if library and library not in {str(x['id']) for x in self.visible_libraries()}:
            raise AuditError('媒体库已变化，请重新选择')
        if len(query) > 200 or len(library) > 128:
            raise AuditError('筛选条件过长')
        scope, scope_args = self.scope_sql('o')
        where = ['o.server=?', 'o.rowid<=?', scope]; args = [self._server, max_rowid]+scope_args
        if library:
            where.append('o.library_id=?'); args.append(library)
        if state == 'working':
            where.append("j.state IN ('queued','sending','waiting')")
        elif state == 'error':
            where.append("(o.state='error' OR j.state='error')")
        elif state:
            where.append('o.state=?'); args.append(state)
        if query:
            where.append("(o.name LIKE ? ESCAPE '\\' OR o.path LIKE ? ESCAPE '\\')")
            escaped = query.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')
            args.extend(['%' + escaped + '%'] * 2)
        return ' AND '.join(where), args

    def _selection(self, action, filters, max_rowid):
        if action not in {'check', 'retry'} or not self._server:
            raise AuditError('批量操作不可用，请稍后重试')
        where, args = self._where(filters, max_rowid)
        eligible = "(o.item_id!='' OR o.state='unindexed')"
        extra = []
        if action == 'retry':
            eligible += " AND o.state IN ('incomplete','pending','unindexed','error')"
            eligible += " AND (j.key IS NULL OR (j.state NOT IN ('queued','sending','waiting') AND j.created<=?))"
            extra.append(self.clock() - RETRY_WINDOW)
        source = 'observations o LEFT JOIN jobs j ON j.key=o.key'
        return source, where, args, eligible, extra

    def bulk_preview(self, action, filters):
        with self.db() as c:
            maximum = c.execute('SELECT COALESCE(MAX(rowid),0) FROM observations WHERE server=?', (self._server,)).fetchone()[0]
            source, where, args, eligible, extra = self._selection(action, filters, maximum)
            matched = c.execute('SELECT count(*) FROM '+source+' WHERE '+where, args).fetchone()[0]
            total = c.execute('SELECT count(*) FROM '+source+' WHERE '+where+' AND '+eligible, args+extra).fetchone()[0]
        return {'request_id': uuid.uuid4().hex, 'action': action, 'filters': filters,
                'max_rowid': maximum, 'matched': matched, 'total': total, 'skipped': matched-total}

    def bulk_start(self, action, filters, request_id, max_rowid, expected_count):
        if not re.fullmatch(r'[a-f0-9]{32}', request_id):
            raise AuditError('无效的批量请求标识')
        source, where, args, eligible, extra = self._selection(action, filters, max_rowid)
        now = self.clock()
        with self.db() as c:
            c.execute('BEGIN IMMEDIATE')
            existing = c.execute('SELECT * FROM bulk_runs WHERE id=?', (request_id,)).fetchone()
            if existing:
                if (existing['server'], existing['action'], existing['filters'], existing['max_rowid']) != (self._server, action, compact(filters), max_rowid):
                    raise AuditError('请求标识与批量范围不一致')
                return {'id': request_id, 'message': '该批量任务已建立，请查看进度'}
            if c.execute("SELECT 1 FROM bulk_runs WHERE server=? AND state IN ('running','cancelling')", (self._server,)).fetchone():
                raise AuditError('已有批量任务执行中，请先完成或停止')
            matched = c.execute('SELECT count(*) FROM '+source+' WHERE '+where, args).fetchone()[0]
            total = c.execute('SELECT count(*) FROM '+source+' WHERE '+where+' AND '+eligible, args+extra).fetchone()[0]
            if total != expected_count:
                raise AuditError('记录状态已变化，请重新确认批量范围')
            if not total:
                raise AuditError('当前筛选没有可处理的条目')
            c.execute('INSERT INTO bulk_runs VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                      (request_id, self._server, action, compact(filters), max_rowid, matched, total, 'running', now, now, ''))
            c.execute('INSERT INTO bulk_items(run_id,key,position) SELECT ?,o.key,o.rowid FROM '+source+' WHERE '+where+' AND '+eligible,
                      [request_id]+args+extra)
        return {'id': request_id, 'message': '批量任务已建立，后台分批执行，可离开页面'}

    def bulk_status(self):
        server = self.get_meta('server', '')
        with self.db() as c:
            row = c.execute("SELECT * FROM bulk_runs WHERE server=? ORDER BY CASE WHEN state IN ('running','cancelling') THEN 0 ELSE 1 END, created DESC LIMIT 1", (server,)).fetchone()
            if not row:
                return None
            data = dict(row)
            data['counts'] = dict(c.execute('SELECT state,count(*) FROM bulk_items WHERE run_id=? GROUP BY state', (row['id'],)).fetchall())
            data['issues'] = [dict(x) for x in c.execute("SELECT o.name,b.detail FROM bulk_items b JOIN observations o ON o.key=b.key WHERE b.run_id=? AND b.state IN ('error','unresolved') ORDER BY b.position DESC LIMIT 20", (row['id'],))]
        data['filters'] = json.loads(data['filters'])
        data['processed'] = data['total'] - data['counts'].get('pending', 0) - data['counts'].get('waiting', 0)
        return data

    def bulk_cancel(self, run_id):
        with self.db() as c:
            c.execute('BEGIN IMMEDIATE')
            run = c.execute('SELECT * FROM bulk_runs WHERE id=? AND server=?', (run_id, self._server)).fetchone()
            if not run:
                raise AuditError('批量任务不存在')
            if run['state'] not in {'running', 'cancelling'}:
                return {'message': '该任务已结束'}
            c.execute("UPDATE bulk_runs SET state='cancelling',updated=? WHERE id=?", (self.clock(), run_id))
            c.execute("UPDATE bulk_items SET state='cancelled',detail='管理员停止，未提交' WHERE run_id=? AND state='pending'", (run_id,))
            # Only cancel this run's exact job attempt. A claimed/sent request is
            # retained for read-back and must never be replayed or falsely undone.
            owned = c.execute("SELECT b.key,b.attempt FROM bulk_items b JOIN jobs j ON j.key=b.key AND j.attempts=b.attempt WHERE b.run_id=? AND b.state='waiting' AND j.state='queued'", (run_id,)).fetchall()
            for item in owned:
                c.execute("UPDATE jobs SET state='cancelled',updated=?,error='管理员停止批量任务，未提交' WHERE key=? AND attempts=? AND state='queued'", (self.clock(), item['key'], item['attempt']))
                c.execute("UPDATE bulk_items SET state='cancelled',detail='管理员停止，未提交' WHERE run_id=? AND key=?", (run_id, item['key']))
                self.event(c, item['key'], '批量停止', '取消尚未提交的补刮任务')
        self._settle_bulk(run_id)
        return {'message': '已停止新增提交；已发送的请求继续回查结果'}

    def _settle_bulk(self, run_id):
        with self.db() as c:
            for item in c.execute("SELECT b.key,b.attempt,j.attempts,j.state,j.error FROM bulk_items b LEFT JOIN jobs j ON j.key=b.key WHERE b.run_id=? AND b.state='waiting'", (run_id,)).fetchall():
                if item['attempts'] != item['attempt']:
                    state, detail = 'error', '单项任务已变更，请查看处理历史'
                elif item['state'] in ACTIVE:
                    continue
                else:
                    state = item['state'] if item['state'] in {'done','unresolved','cancelled','error'} else 'error'
                    detail = item['error'] or ''
                c.execute('UPDATE bulk_items SET state=?,detail=? WHERE run_id=? AND key=?', (state, detail, run_id, item['key']))
            remaining = c.execute("SELECT 1 FROM bulk_items WHERE run_id=? AND state IN ('pending','waiting') LIMIT 1", (run_id,)).fetchone()
            if not remaining:
                c.execute("UPDATE bulk_runs SET state=CASE WHEN state='cancelling' THEN 'cancelled' ELSE 'done' END,updated=? WHERE id=? AND state IN ('running','cancelling')", (self.clock(), run_id))

    def _many(self, ids):
        ids = sorted(set(ids))
        if not ids:
            return {}
        if not all(ID_RE.fullmatch(x) for x in ids):
            raise AuditError('批量条目标识无效')
        data = self.client.call('GET', '/Items', params={'Ids': ','.join(ids), 'Fields': FIELDS, 'EnableUserData': 'false'})
        if not isinstance(data, dict) or not isinstance(data.get('Items'), list):
            raise AuditError('Emby 批量回查响应不完整')
        found = {}
        for item in data['Items']:
            key = str(item.get('Id') or '')
            if key not in ids or key in found:
                raise AuditError('Emby 批量回查返回了不匹配的条目')
            found[key] = item
        return found

    def _check_batch(self, run_id, rows):
        allowed = {str(x['id']) for x in self.visible_libraries()}
        with self.db() as c:
            for row in rows:
                if row['library_id'] not in allowed:
                    c.execute("UPDATE bulk_items SET state='skipped',detail=? WHERE run_id=? AND key=? AND state='pending'",
                              ('媒体库已排除，未执行回查',run_id,row['key']))
        rows = [r for r in rows if r['library_id'] in allowed]
        items = self._many([r['item_id'] for r in rows if r['item_id']])
        parents = self._many([str(x['SeriesId']) for x in items.values() if x.get('Type') == 'Episode' and x.get('SeriesId')])
        for row in rows:
            if self.stop_event.is_set():
                return
            with self.db() as c:
                if not c.execute("SELECT 1 FROM bulk_runs WHERE id=? AND state='running'", (run_id,)).fetchone():
                    return
            state, detail = 'done', '已回查当前 Emby 资料'
            try:
                if not row['item_id']:
                    self.check_one(row['key'])
                else:
                    item = items.get(row['item_id'])
                    if not item:
                        raise AuditError('Emby 条目不存在')
                    if item.get('Path') != row['path']:
                        raise AuditError('条目路径已改变，请等待重新盘点')
                    series = parents.get(str(item.get('SeriesId')))
                    if item.get('Type') == 'Episode' and item.get('SeriesId') and series is None:
                        raise AuditError('所属剧集资料暂不可用')
                    self.observe(item, self.library(row['library_id']), series)
            except AuditError as exc:
                state, detail = 'error', str(exc)
            with self.db() as c:
                c.execute("UPDATE bulk_items SET state=?,detail=? WHERE run_id=? AND key=? AND state='pending'", (state, detail, run_id, row['key']))
                self.event(c, row['key'], '批量回查' if state == 'done' else '批量回查失败', detail)

    def _queue_batch(self, run_id):
        now = self.clock()
        allowed = {str(x['id']) for x in self.visible_libraries()}
        scope, scope_args = self.scope_sql('o')
        with self.db() as c:
            c.execute('BEGIN IMMEDIATE')
            if not c.execute("SELECT 1 FROM bulk_runs WHERE id=? AND state='running'", (run_id,)).fetchone():
                return
            active = c.execute("SELECT count(*) FROM jobs j JOIN observations o ON o.key=j.key WHERE o.server=? AND "+scope+" AND j.state IN ('queued','sending','waiting')", [self._server]+scope_args).fetchone()[0]
            capacity = max(0, min(5, MAX_ACTIVE_JOBS-active))
            rows = c.execute("SELECT b.key,o.state,o.item_id,o.library_id FROM bulk_items b JOIN observations o ON o.key=b.key WHERE b.run_id=? AND b.state='pending' ORDER BY b.position LIMIT ?", (run_id, capacity)).fetchall()
            for row in rows:
                job = c.execute('SELECT * FROM jobs WHERE key=?', (row['key'],)).fetchone()
                reason = ''
                if row['library_id'] not in allowed:
                    reason = '媒体库已排除，未执行补刮'
                elif row['state'] not in {'incomplete','pending','unindexed','error'} or (not row['item_id'] and row['state'] != 'unindexed'):
                    reason = '状态已变化，不需要或不适合自动补刮'
                elif job and (job['state'] in ACTIVE or now-job['created'] < RETRY_WINDOW):
                    reason = '已有任务或仍在冷却期'
                if reason:
                    c.execute("UPDATE bulk_items SET state='skipped',detail=? WHERE run_id=? AND key=?", (reason, run_id, row['key']))
                    continue
                attempt = (job['attempts'] if job else 0)+1
                c.execute('INSERT OR REPLACE INTO jobs VALUES (?,?,?,?,?,?,?,?)', (row['key'],'queued',now,now,now,now+RETRY_WINDOW,attempt,''))
                c.execute("UPDATE bulk_items SET state='waiting',attempt=? WHERE run_id=? AND key=?", (attempt, run_id, row['key']))
                self.event(c, row['key'], '批量补刮排队', '先回查当前资料，再按需提交；保留已有资料和图片')

    def bulk_step(self):
        with self.db() as c:
            run = c.execute("SELECT * FROM bulk_runs WHERE server=? AND state IN ('running','cancelling') LIMIT 1", (self._server,)).fetchone()
        if not run:
            return
        self._settle_bulk(run['id'])
        if run['state'] != 'running':
            return
        try:
            if run['action'] == 'check':
                with self.db() as c:
                    rows = c.execute("SELECT o.* FROM bulk_items b JOIN observations o ON o.key=b.key WHERE b.run_id=? AND b.state='pending' ORDER BY b.position LIMIT ?", (run['id'], CHECK_BATCH)).fetchall()
                if rows:
                    self._check_batch(run['id'], rows)
            else:
                self._queue_batch(run['id'])
            with self.db() as c:
                c.execute("UPDATE bulk_runs SET error='',updated=? WHERE id=?", (self.clock(), run['id']))
        except AuditError as exc:
            with self.db() as c:
                c.execute('UPDATE bulk_runs SET error=?,updated=? WHERE id=?', (str(exc), self.clock(), run['id']))
            raise
        self._settle_bulk(run['id'])

    def job_step(self):
        # Keep existing single-item submissions and their read-back behavior.
        super().job_step()
        self.bulk_step()

    def listing(self, *args, **kwargs):
        result = super().listing(*args, **kwargs)
        result['bulk'] = self.bulk_status()
        return result
