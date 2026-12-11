"""Daily FCloudPan check-in with persistent result, retries and live status."""
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import re
import sqlite3
import time
from zoneinfo import ZoneInfo

ZONE=ZoneInfo('Asia/Shanghai')

def parse_clock(value):
    value=str(value or '09:00')
    if not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d',value): raise ValueError('执行时间必须为有效的 HH:MM')
    return value

def on(value): return value in (True,1,'1','true','on','yes')

def next_time(clock,done=False,now=None):
    now=now or dt.datetime.now(ZONE); hh,mm=map(int,parse_clock(clock).split(':'))
    due=now.replace(hour=hh,minute=mm,second=0,microsecond=0)
    return (due+dt.timedelta(days=1) if done else max(due,now)).isoformat()

class CheckinService:
    def __init__(self,path,plugin,api,now=None):
        self.path=path;self.plugin=plugin;self.api=api;self.now=now or (lambda:dt.datetime.now(ZONE))
        with self.db() as c:
            c.execute('''CREATE TABLE IF NOT EXISTS studio_checkin_runs (
                account_key TEXT, day TEXT, mode TEXT, trigger_type TEXT, status TEXT,
                attempts INTEGER DEFAULT 0, reward INTEGER, balance INTEGER, message TEXT,
                attempted_at TEXT, finished_at TEXT, next_retry REAL DEFAULT 0,
                PRIMARY KEY(account_key,day))''')
    @contextlib.contextmanager
    def db(self):
        c=sqlite3.connect(self.path,timeout=20);c.row_factory=sqlite3.Row
        try:
            with c: yield c
        finally: c.close()
    def key(self):
        token=self.plugin._token()
        if not token: raise ValueError('未配置 FCloudPan 写入 Key')
        base=str(self.plugin._get_config().get('base_url') or 'https://fcloudpan.com')
        return hashlib.sha256((base+'\0'+token).encode()).hexdigest()
    def config(self):
        cfg=self.plugin._get_config()
        mode=str(cfg.get('checkin_mode') or 'STANDARD').upper()
        if mode not in {'STANDARD','LAS_VEGAS'}:raise ValueError('签到模式无效')
        with self.db() as c:
            r=c.execute("SELECT enabled FROM plugin_state WHERE plugin_id='fcloudpan'").fetchone()
        return {'enabled':bool(r and r[0]) and on(cfg.get('auto_checkin')),'mode':mode,'time':parse_clock(cfg.get('checkin_time'))}
    def latest(self,day=None):
        with self.db() as c:
            row=c.execute('SELECT * FROM studio_checkin_runs WHERE account_key=? AND day=?',(self.key(),day or self.now().date().isoformat())).fetchone()
        return dict(row) if row else None
    def history(self):
        with self.db() as c:
            rows=[dict(r) for r in c.execute('SELECT * FROM studio_checkin_runs WHERE account_key=? ORDER BY day DESC LIMIT 30',(self.key(),))]
        for r in rows:r.pop('account_key',None)
        return rows
    def status(self):
        cfg=self.config(); last=self.latest(); done=bool(last and last['status']=='success')
        next_run=next_time(cfg['time'],done or bool(last and last['attempts']>=3),self.now())
        if last and last['status']=='failed' and last['attempts']<3 and last['next_retry']>time.time():
            next_run=dt.datetime.fromtimestamp(last['next_retry'],ZONE).isoformat()
        return dict(cfg,timezone='Asia/Shanghai',next_run_at=next_run if cfg['enabled'] else None,history=self.history())
    def run_once(self,mode,trigger='daily'):
        if mode not in {'STANDARD','LAS_VEGAS'}:raise ValueError('签到模式无效')
        key=self.key(); now=self.now(); day=now.date().isoformat()
        lock=open(self.path+'.studio-checkin.lock','a')
        try:
            try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:return {'code':0,'message':'签到正在执行，请稍后查看记录','data':{'inProgress':True}}
            previous=self.latest(day)
            if previous and previous['status']=='success':
                return {'code':0,'message':'今日已签到','data':{'alreadyCheckedIn':True,'reward':previous['reward'],'balanceAfter':previous['balance']}}
            attempts=int((previous or {}).get('attempts') or 0)
            if trigger=='daily' and (attempts>=3 or float((previous or {}).get('next_retry') or 0)>time.time()):return None
            with self.db() as c:
                c.execute('''INSERT INTO studio_checkin_runs(account_key,day,mode,trigger_type,status,attempts,attempted_at)
                   VALUES(?,?,?,?,'processing',?,?) ON CONFLICT(account_key,day) DO UPDATE SET
                   mode=excluded.mode,trigger_type=excluded.trigger_type,status='processing',attempts=excluded.attempts,attempted_at=excluded.attempted_at''',
                   (key,day,mode,trigger,attempts+1,now.isoformat()))
            try:
                # Use the user's configured read/write Key split. Probe before
                # retrying any write whose response may have been lost.
                existing=self.api('/api/check-in').get('data',{})
                if existing.get('today')!=day or not isinstance(existing.get('checkedInToday'),bool):raise ValueError('无法确认今日签到状态')
                if existing['checkedInToday']:
                    result={'code':0,'message':'今日已签到，已同步记录','data':{'alreadyCheckedIn':True,'reward':existing.get('todayReward'),'balanceAfter':existing.get('points')}}
                else:
                    result=self.api('/api/check-in',method='POST',payload={'mode':mode})
                remote=result.get('data') or {}
                if not isinstance(remote,dict) or not any(k in remote for k in ('reward','alreadyCheckedIn','balanceAfter')):raise ValueError('签到返回未包含确认信息')
                message=str(result.get('message') or '签到完成')[:300]
                with self.db() as c:
                    c.execute("UPDATE studio_checkin_runs SET status='success',reward=?,balance=?,message=?,finished_at=?,next_retry=0 WHERE account_key=? AND day=?",
                              (remote.get('reward'),remote.get('balanceAfter'),message,self.now().isoformat(),key,day))
                self.plugin.log(f'定时签到：{day} {message}',level='info',notify=False)
                return result
            except Exception as e:
                message=str(getattr(e,'detail','') or (str(e) if isinstance(e,ValueError) else type(e).__name__))[:300]
                # Before any retry, GET must affirm that no check-in happened.
                with self.db() as c:c.execute("UPDATE studio_checkin_runs SET status='failed',message=?,next_retry=? WHERE account_key=? AND day=?",(message,time.time()+300,key,day))
                self.plugin.log('定时签到未完成：'+message,level='warning',notify=False)
                raise
        finally:lock.close()
    async def tick(self):
        import asyncio
        cfg=self.config();now=self.now()
        if cfg['enabled'] and now.strftime('%H:%M')>=cfg['time']:
            await asyncio.to_thread(self.run_once,cfg['mode'],'daily')
