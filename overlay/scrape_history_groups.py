"""Read-only grouped views over current observations. Never merges media records."""
import base64
import json
import math

from .scrape_history import AuditError, STATES
from .scrape_history_bulk import BulkHistory
from .scrape_history_episodes import EpisodeTotals

# Emby SeriesId is authoritative; titles and TMDB alone must not merge unrelated
# libraries/remakes. Entries without a parent stay independently inspectable.
GROUP_EXPR = """CASE
 WHEN kind='Series' AND item_id!='' THEN 'series:'||item_id
 WHEN kind='Episode' AND COALESCE(json_extract(snapshot,'$.SeriesId'),'')!=''
 THEN 'series:'||CAST(json_extract(snapshot,'$.SeriesId') AS TEXT)
 ELSE 'item:'||key END"""


class GroupedHistory(BulkHistory):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        with self.db() as c:
            c.execute('CREATE INDEX IF NOT EXISTS observation_group_v1 ON observations(server,library_id,('+GROUP_EXPR+'),checked_at DESC)')
            c.execute('CREATE VIEW IF NOT EXISTS grouped_observations_v1 AS SELECT *,('+GROUP_EXPR+') AS group_identity FROM observations')
        self.episode_totals = EpisodeTotals(self)

    @staticmethod
    def token(library, identity):
        return base64.urlsafe_b64encode(json.dumps([library,identity],separators=(',',':')).encode()).decode().rstrip('=')

    @staticmethod
    def untoken(value):
        try:
            data=json.loads(base64.urlsafe_b64decode(value+'='*(-len(value)%4)))
            if not isinstance(data,list) or len(data)!=2 or not all(isinstance(x,str) for x in data):raise ValueError()
            if len(data[0])>128 or len(data[1])>256 or not data[1].startswith(('series:','item:')):raise ValueError()
            return data
        except (ValueError,TypeError,UnicodeError):
            raise AuditError('分组标识无效') from None

    def group_filter(self, library='', state='', query=''):
        if state and state not in STATES:raise AuditError('状态筛选无效')
        scope, scope_args = self.scope_sql('o')
        where=['o.server=?',scope];args=[self.get_meta('server','')]+scope_args
        if library:where.append('o.library_id=?');args.append(library)
        if state=='working':where.append("j.state IN ('queued','sending','waiting')")
        elif state=='error':where.append("(o.state='error' OR j.state='error')")
        elif state:where.append('o.state=?');args.append(state)
        if query:
            where.append("(o.name LIKE ? ESCAPE '\\' OR o.path LIKE ? ESCAPE '\\')")
            q=query.replace('\\','\\\\').replace('%','\\%').replace('_','\\_')
            args.extend(['%'+q+'%']*2)
        return ' AND '.join(where),args

    def group_listing(self, library='', state='', query='', page=1, page_size=20):
        if page_size not in {10,20,50}:raise AuditError('每页分组数必须为 10、20 或 50')
        where,args=self.group_filter(library,state,query)
        source='grouped_observations_v1 o LEFT JOIN jobs j ON j.key=o.key'
        grouped=' FROM '+source+' WHERE '+where+' GROUP BY o.library_id,o.group_identity'
        with self.db() as c:
            c.execute('BEGIN')
            sizes=c.execute('SELECT count(*),COALESCE(sum(n),0) FROM (SELECT count(*) n'+grouped+')',args).fetchone()
            total,records=sizes;pages=max(1,math.ceil(total/page_size));page=max(1,min(page,pages))
            rows=c.execute('''SELECT o.library_id,o.group_identity,MAX(o.library_name) library_name,
              COALESCE(MAX(CASE WHEN o.kind='Series' THEN o.name END),
                       MAX(NULLIF(json_extract(o.snapshot,'$.SeriesName'),'')),MAX(o.name)) name,
              MAX(CASE WHEN o.kind IN ('Series','Episode') THEN 1 ELSE 0 END) is_series,
              MAX(o.tmdb) tmdb,COUNT(*) total,SUM(o.kind='Episode') episodes,
              MAX(o.checked_at) checked_at,
              SUM(CASE WHEN j.state IN ('queued','sending','waiting') THEN 1 ELSE 0 END) working,
              SUM(CASE WHEN o.state='ok' THEN 1 ELSE 0 END) ok,
              SUM(CASE WHEN o.state IN ('incomplete','mismatch','unindexed') THEN 1 ELSE 0 END) attention,
              SUM(CASE WHEN o.state='error' OR j.state='error' THEN 1 ELSE 0 END) errors
            '''+grouped+' ORDER BY checked_at DESC,o.library_id,o.group_identity LIMIT ? OFFSET ?',args+[page_size,(page-1)*page_size]).fetchall()
            scope, scope_args = self.scope_sql('o')
            counts=dict(c.execute('SELECT state,count(*) FROM observations o WHERE o.server=? AND '+scope+' GROUP BY state',[args[0]]+scope_args).fetchall())
            groups=[]
            for row in rows:
                group=dict(row)
                if group['is_series']:
                    group['episode_progress']=self.episode_totals.describe(c,args[0],group['library_id'],group['group_identity'])
                group['id']=self.token(group.pop('library_id'),group.pop('group_identity'));groups.append(group)
        self.episode_totals.request(groups)
        server=args[0]
        return {'groups':groups,'total':total,'record_total':records,'page':page,'pages':pages,'page_size':page_size,
                'counts':counts,'states':STATES,'libraries':self.visible_libraries(),
                'inventory':self.get_meta('inventory:'+server,{}),'heartbeat':self.get_meta('heartbeat',0),
                'error':self.get_meta('connection_error',''),'bulk':self.bulk_status()}

    def group_items(self, group_id, library='', state='', query='', page=1):
        group_library,identity=self.untoken(group_id)
        where,args=self.group_filter(library,state,query)
        where+=' AND o.library_id=? AND o.group_identity=?';args += [group_library,identity]
        source='grouped_observations_v1 o LEFT JOIN jobs j ON j.key=o.key'
        with self.db() as c:
            c.execute('BEGIN')
            total=c.execute('SELECT count(*) FROM '+source+' WHERE '+where,args).fetchone()[0]
            pages=max(1,math.ceil(total/50));page=max(1,min(page,pages))
            rows=c.execute('''SELECT o.*,j.state job_state,j.attempts,j.error job_error FROM '''+source+' WHERE '+where+'''
              ORDER BY CASE WHEN o.kind='Series' THEN 0 ELSE 1 END,
                       COALESCE(o.season,-1),COALESCE(o.episode,-1),o.path,o.key LIMIT 50 OFFSET ?''',args+[(page-1)*50]).fetchall()
        items=[]
        for row in rows:
            item=dict(row);item['reasons']=json.loads(item['reasons']);item.pop('snapshot');item.pop('fingerprint');item.pop('group_identity');items.append(item)
        return {'id':group_id,'items':items,'total':total,'page':page,'pages':pages,'page_size':50}
