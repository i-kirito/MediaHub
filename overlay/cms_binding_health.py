"""Read-only CMS checks and private rebind reminders for every bound user.

No credentials, media paths or account permissions are read or modified. Only
binding IDs, update stamps, health states and delivery receipts are persisted.
"""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager, asynccontextmanager
import fcntl
import hashlib
import json
import logging
from pathlib import Path
import re
import sqlite3
import threading
import time
from typing import Any

logger = logging.getLogger(__name__)
NORMAL_INTERVAL = 6 * 3600
CONFIRM_INTERVAL = 300
RETRY_INTERVAL = 900


def classify_login_info(payload: Any) -> str:
    """Require an explicit account-login failure; empty/error is unknown."""
    if not isinstance(payload, dict):
        return "unknown"
    code = str(payload.get("code", ""))
    if code in {"401", "403", "408", "425", "429", "502", "503", "504"}:
        return "unknown"
    data = payload.get("data")
    if code in {"0", "200"} and isinstance(data, dict):
        if (str(data.get("user_name") or data.get("username") or "").strip()
                and data.get("size_total") is not None and data.get("size_used") is not None):
            return "valid"
    message = str(payload.get("message") or payload.get("msg") or "").lower()
    if re.search(r"timeout|timed out|network|connection|rate.limit|captcha|超时|网络|连接|频繁|限流|验证码|风控", message):
        return "unknown"
    if code not in {"0", "200"} and re.search(
        r"(?:cookie|115|登[录陆]).{0,20}(?:已?失效|已?过期|未登[录陆])"
        r"|(?:请|需要)重新(?:扫码)?登[录陆]|not logged in|(?:cookie|login) (?:has )?(?:expired|invalid)",
        message,
    ):
        return "expired"
    return "unknown"


def _positive_id(value: Any) -> str:
    text = str(value or "").strip()
    return text if re.fullmatch(r"[1-9][0-9]{0,18}", text) else ""


def _items(payload: Any) -> list[dict]:
    from .cms_client import _items_from
    return list(_items_from(payload))


class BindingHealthMonitor:
    def __init__(self, *, cms: Any, integration: Any, database: str,
                 system_database: str, legacy_database: str = "", clock=time.time):
        self.cms, self.integration = cms, integration
        self.database, self.system_database = str(database), str(system_database)
        self.legacy_database, self.clock = str(legacy_database), clock
        self.stop_event = threading.Event()
        self.last_report: dict = {}
        Path(self.database).parent.mkdir(parents=True, exist_ok=True)
        with self.db() as c:
            c.execute('''CREATE TABLE IF NOT EXISTS binding_health (
                emby_id TEXT PRIMARY KEY, bind_id INTEGER NOT NULL, stamp TEXT NOT NULL,
                recipient TEXT NOT NULL, state TEXT NOT NULL, bad_checks INTEGER NOT NULL,
                checked_at REAL NOT NULL, next_check REAL NOT NULL, sent_at REAL NOT NULL DEFAULT 0,
                sending_until REAL NOT NULL DEFAULT 0, delivery TEXT NOT NULL DEFAULT '')''')

    @contextmanager
    def db(self):
        c = sqlite3.connect(self.database, timeout=10)
        c.row_factory = sqlite3.Row
        try:
            with c:
                yield c
        finally:
            c.close()

    def recipients(self) -> dict[str, str]:
        c = sqlite3.connect('file:'+self.system_database+'?mode=ro', uri=True)
        try:
            rows = c.execute('SELECT emby_user_id,tg_user_id FROM tg_user_bindings').fetchall()
        finally:
            c.close()
        counts = Counter(str(row[0]) for row in rows if row[0])
        return {str(emby): _positive_id(tg) for emby,tg in rows if emby and counts[str(emby)] == 1 and _positive_id(tg)}

    def inventory(self) -> dict[str, dict]:
        rows = []
        for page in range(1, 101):
            batch = _items(self.cms._request('GET', '/api/emby/users', '115 binding health inventory',
                                            params={'page':page, 'page_size':200}))
            rows.extend(batch)
            if len(batch) < 200:
                break
        else:
            raise RuntimeError('incomplete_inventory')
        accounts = self.cms._list_accounts(allow_stale=False)
        acount = Counter(a.id for a in accounts)
        amap = {a.id:a for a in accounts if acount[a.id] == 1}
        counts = Counter(str(row.get('emby_id') or '') for row in rows)
        targets = {}
        placeholder = getattr(self.cms.settings, 'placeholder_account_id', None)
        for row in rows:
            emby = str(row.get('emby_id') or '')
            account = _positive_id(row.get('bind_115_id'))
            if not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', emby) or counts[emby] != 1 or not account:
                continue
            aid = int(account)
            if placeholder is not None and aid == int(placeholder):
                continue
            a = amap.get(aid)
            stamp = hashlib.sha256(json.dumps([aid, a.user_id if a else '', a.last_update_time if a else 'missing']).encode()).hexdigest()
            targets[emby] = {'emby_id':emby, 'bind_id':aid, 'stamp':stamp, 'exists':a is not None}
        return targets

    def legacy_sent(self, emby: str) -> float:
        if not self.legacy_database:
            return 0
        try:
            c = sqlite3.connect('file:'+self.legacy_database+'?mode=ro', uri=True)
            try:
                row = c.execute('''SELECT n.sent_at FROM gate_notification_state n
                    JOIN gate_records g ON g.emby_id=n.emby_id
                    WHERE n.emby_id=? AND n.event='115_binding_unhealthy'
                    AND g.last_error='binding_unhealthy' ''', (emby,)).fetchone()
                return float(row[0] or 0) if row else 0
            finally:
                c.close()
        except sqlite3.Error:
            return 0

    def load(self, emby: str) -> dict | None:
        with self.db() as c:
            row = c.execute('SELECT * FROM binding_health WHERE emby_id=?', (emby,)).fetchone()
            return dict(row) if row else None

    def save(self, row: dict) -> None:
        with self.db() as c:
            c.execute('''INSERT INTO binding_health
                (emby_id,bind_id,stamp,recipient,state,bad_checks,checked_at,next_check,sent_at,sending_until,delivery)
                VALUES (:emby_id,:bind_id,:stamp,:recipient,:state,:bad_checks,:checked_at,:next_check,:sent_at,:sending_until,:delivery)
                ON CONFLICT(emby_id) DO UPDATE SET bind_id=excluded.bind_id,stamp=excluded.stamp,
                recipient=excluded.recipient,state=excluded.state,bad_checks=excluded.bad_checks,
                checked_at=excluded.checked_at,next_check=excluded.next_check,sent_at=excluded.sent_at,
                sending_until=excluded.sending_until,delivery=excluded.delivery''', row)

    def _notify(self, row: dict, now: float) -> bool:
        if not row['recipient'] or self.integration is None:
            row['delivery'] = 'no_verified_tg'
            return False
        # Re-read both mappings immediately before sending; a concurrent rebind
        # or recipient change invalidates this observation.
        target = self.inventory().get(row['emby_id'])
        if (not target or target['bind_id'] != row['bind_id'] or target['stamp'] != row['stamp']
                or self.recipients().get(row['emby_id']) != row['recipient']):
            row['delivery'] = 'binding_changed'
            return False
        row['sending_until'] = now + 1800
        row['delivery'] = 'sending'
        self.save(row)
        try:
            ok = self.integration.notify_binding_unhealthy(row['emby_id'], subject_id=row['recipient'], chat_id=row['recipient']) is True
        except Exception:
            ok = False
        row['sending_until'] = 0
        row['delivery'] = 'sent' if ok else 'retry'
        if ok:
            row['sent_at'] = now
        return ok

    def run_once(self) -> dict:
        report = {'checked':0, 'valid':0, 'suspect':0, 'expired':0, 'unknown':0, 'notified':0, 'skipped':0}
        # Separate file descriptions make this exclusion work across instances
        # and processes; a crashed worker releases the OS lock automatically.
        with open(self.database+'.lock', 'a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return {'busy':True}
            try:
                targets, recipients = self.inventory(), self.recipients()
            except Exception:
                self.last_report = {'inventory_unavailable':True}
                logger.warning('[EP115-HEALTH] inventory_unavailable')
                return self.last_report
            report['bound_users'] = len(targets)
            cache = {}
            for emby, target in targets.items():
                if self.stop_event.is_set():
                    break
                now = float(self.clock())
                recipient = recipients.get(emby, '')
                row = self.load(emby)
                identity = (target['bind_id'], target['stamp'], recipient)
                if row is None or (row['bind_id'],row['stamp'],row['recipient']) != identity:
                    row = dict(target, recipient=recipient, state='unknown', bad_checks=0,
                               checked_at=0, next_check=0, sent_at=self.legacy_sent(emby) if row is None else 0,
                               sending_until=0, delivery='')
                if now < row['next_check'] or now < row['sending_until']:
                    report['skipped'] += 1
                    continue
                key = (target['bind_id'], target['stamp'])
                if key not in cache:
                    try:
                        result = self.cms.check_account_login_info(target['bind_id']) if target['exists'] else {}
                        ok = result.get('ok')
                        cache[key] = 'valid' if ok is True else ('expired' if ok is False else 'unknown')
                    except Exception:
                        cache[key] = 'unknown'
                state = cache[key]
                report['checked'] += 1
                if state == 'valid':
                    row.update(state='valid', bad_checks=0, sent_at=0, sending_until=0, delivery='', next_check=now+NORMAL_INTERVAL)
                elif state == 'unknown':
                    # Unknown does not recover a previously notified outage.
                    row.update(state='unknown', bad_checks=0, next_check=now+RETRY_INTERVAL)
                else:
                    previous_bad = row['bad_checks'] > 0 and now-row['checked_at'] >= CONFIRM_INTERVAL
                    row['bad_checks'] = row['bad_checks']+1 if previous_bad else 1
                    state = 'expired' if row['bad_checks'] >= 2 else 'suspect'
                    row.update(state=state, next_check=now+(NORMAL_INTERVAL if row['sent_at'] else CONFIRM_INTERVAL))
                    if state == 'expired' and not row['sent_at'] and now >= row['sending_until']:
                        try:
                            if self._notify(row, now):
                                report['notified'] += 1
                                row['next_check'] = now+NORMAL_INTERVAL
                            else:
                                row['next_check'] = now+RETRY_INTERVAL
                        except Exception:
                            row.update(delivery='retry', next_check=now+RETRY_INTERVAL)
                row['checked_at'] = now
                self.save(row)
                report[state] += 1
            self.last_report = dict(report, checked_at=float(self.clock()))
            logger.info('[EP115-HEALTH] scan %s', json.dumps(report, sort_keys=True))
            return self.last_report

    def run_forever(self):
        if self.stop_event.wait(60):
            return
        while not self.stop_event.is_set():
            try:
                self.run_once()
            except Exception:
                logger.warning('[EP115-HEALTH] scan_unavailable')
            if self.stop_event.wait(CONFIRM_INTERVAL):
                return


def install_binding_health_monitor(app, *, cms, integration, settings):
    existing = getattr(app.state, 'ep115_binding_health', None)
    if existing is not None:
        return existing
    from app.core.database import SYSTEM_DB_PATH
    monitor = BindingHealthMonitor(cms=cms, integration=integration,
        database=str(Path(SYSTEM_DB_PATH).parent/'cms-115-health.sqlite3'),
        system_database=SYSTEM_DB_PATH, legacy_database=settings.gate_db_path)
    original = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        async with original(application) as state:
            monitor.stop_event.clear()
            thread = threading.Thread(target=monitor.run_forever, name='cms-115-health', daemon=True)
            thread.start()
            try:
                yield state
            finally:
                monitor.stop_event.set()
                thread.join(timeout=2)

    app.router.lifespan_context = lifespan
    app.state.ep115_binding_health = monitor
    return monitor
