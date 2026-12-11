"""Read the real HDHive jobs and associate them with RSS/FCloudPan outcomes."""
import contextlib
import json
import sqlite3

def decode(value):
    try:return json.loads(value or '{}')
    except (ValueError,TypeError):return {}

def read_history(path,limit=100):
    with contextlib.closing(sqlite3.connect(path,timeout=20)) as c:
        c.row_factory=sqlite3.Row
        tables={r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        rss={}
        if 'studio_rss_items' in tables:
            for row in c.execute('SELECT * FROM studio_rss_items ORDER BY updated_at DESC'):
                d=decode(row['data']);jid=d.get('job_id')
                if jid and int(jid) not in rss:rss[int(jid)]=(dict(row),d)
        forwards={};legacy=[]
        if 'studio_forward_jobs' in tables:
            for row in c.execute('SELECT * FROM studio_forward_jobs ORDER BY updated_at DESC'):
                r=dict(row)
                if r.get('resource_id'):forwards[r['resource_id']]=r
                else:legacy.append(r)
        result=[];linked=set()
        if 'hdhive_unlock_jobs' in tables:
            for row in c.execute("SELECT * FROM hdhive_unlock_jobs WHERE origin='studio_rss' ORDER BY id DESC LIMIT ?",(max(100,limit),)):
                j=dict(row);r,d=rss.get(j['id'],({},{}));out=decode(j.get('result_data'));remote=r.get('remote_id')
                f=forwards.get(remote,{})
                if remote:linked.add(remote)
                result.append({'title':d.get('media',{}).get('title') or j['title'],
                    'status':r.get('stage') or f.get('status') or 'unpublished',
                    'source':'TMDB 热门' if str(r.get('source','')).startswith('tmdb') else '新增资源',
                    'unlock_job_id':j['id'],'unlock_status':j['status'],'points_cost':j.get('points_cost'),
                    'transfer_status':out.get('transfer',{}).get('status'),
                    'created_at':str(j['created_at']).replace(' ','T')+'+08:00',
                    'resource_id':remote,'resource_url':r.get('resource_url') or f.get('resource_url'),
                    'message':r.get('message') or j.get('error_message') or '', 'run_id':r.get('run_id')})
        for f in list(forwards.values())+legacy:
            if f.get('resource_id') in linked:continue
            result.append({'title':f['title'],'status':f['status'],'source':'单独转发',
                'unlock_job_id':None,'unlock_status':None,'transfer_status':None,
                'created_at':str(f['created_at']).replace(' ','T')+'Z',
                'resource_id':f.get('resource_id'),'resource_url':f.get('resource_url'),'message':f.get('message','')})
        # ISO offsets differ; convert before comparing to avoid UTC/local ordering errors.
        from datetime import datetime
        result.sort(key=lambda r:datetime.fromisoformat(r['created_at'].replace('Z','+00:00')).timestamp(),reverse=True)
        return result[:limit]
