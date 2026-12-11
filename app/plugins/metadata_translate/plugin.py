"""Native EmbyPulse plugin: preview first, bounded opt-in library translation."""
from __future__ import annotations
import copy
import fcntl
import hashlib
import json
import logging
import re
import threading
import time
from pathlib import Path
from contextlib import contextmanager
import requests
from fastapi import Depends, HTTPException, Request
from app.core.config import cfg
from app.core.deps import CurrentUser, require_admin
from app.plugins.base import PluginBase
from .core import Translator, TranslationError, Store, DEFAULT_MODEL, clean_settings, chinese, digest
from .history import public_record, capture_readback, stage

DATA = Path('/workspace/data/plugin-data/metadata_translate')
VOLATILE = {'Etag','DateLastRefreshed','UserData','ImageBlurHashes','PrimaryImageAspectRatio'}
SENSITIVE_DTO = {'People','UserData'}

class MetadataTranslatePlugin(PluginBase):
    id = 'metadata_translate'
    name = '元数据中文翻译'
    description = '优先复用 TMDB 中文资料，使用 AxonHub MiniMax 翻译外文简介；保留原文和处理记录'
    icon = 'fa-language'
    icon_color = 'from-violet-500 to-purple-600'
    version = '1.1.0'
    author = 'MediaHub'
    panel_enabled = True
    panel_button_text = '翻译管理'
    panel_button_icon = 'fa-language'
    panel_button_color = 'text-violet-500'
    panel_has_style = True
    panel_hide_config = True

    def __init__(self):
        super().__init__()
        self.store = Store(DATA/'translations.sqlite3')
        self.stop = threading.Event()
        self.thread = None
        self.http = requests.Session()
        self.admin_id = None
        self._routes()

    def get_config_schema(self):
        return [{'key':'api_key','label':'AxonHub API Key','type':'password'}]

    def settings(self):
        raw = self._get_config()
        return clean_settings({'base_url':'','model':DEFAULT_MODEL,**raw})

    def _encrypt_config_fields(self, raw):
        # Called by the native save-config API as well as our own settings endpoint.
        old = self._get_config()
        clean = clean_settings({**old,**raw})
        key = raw.get('api_key')
        if key:
            if not isinstance(key,str) or len(key)>4096 or '\n' in key: raise TranslationError('API Key 无效')
            if key == old.get('api_key'): clean['api_key'] = key
            else: clean['api_key'] = self.encrypt_field(key.strip())
        elif old.get('api_key'): clean['api_key'] = old['api_key']
        return clean

    def translator(self):
        raw = self._get_config()
        return Translator(self.settings(),self.decrypt_field(raw.get('api_key') or ''),self.store)

    def api(self, method, path, **kwargs):
        host = str(cfg.get('emby_host') or '').rstrip('/')
        if host.endswith('/emby'): host=host[:-5]
        token = cfg.get('emby_api_key')
        if not host or not token: raise TranslationError('Emby 连接尚未配置')
        try:
            r=self.http.request(method,host+'/emby/'+path,headers={'X-Emby-Token':token},
                                timeout=(5,25),allow_redirects=False,**kwargs)
            if not 200<=r.status_code<300: raise TranslationError('Emby 请求失败（HTTP %s）'%r.status_code)
            return r.json() if r.content else None
        except (requests.RequestException,ValueError):
            raise TranslationError('Emby 连接或响应异常，请稍后回查') from None

    def item(self, iid):
        if not str(iid).isdigit(): raise TranslationError('请输入 Emby 条目数字 ID')
        if not self.admin_id:
            self.admin_id = next((u['Id'] for u in self.api('GET','Users') if u.get('Policy',{}).get('IsAdministrator')),None)
        if not self.admin_id: raise TranslationError('未找到 Emby 管理员')
        value=self.api('GET',f'Users/{self.admin_id}/Items/{iid}')
        if value.get('TagItems') and not value.get('Tags'):value['Tags']=[x['Name'] for x in value['TagItems'] if x.get('Name')]
        return value

    def libraries(self):
        return self.api('GET','Library/VirtualFolders')

    @contextmanager
    def lock(self):
        DATA.mkdir(parents=True,exist_ok=True)
        with (DATA/'worker.lock').open('a') as f:
            try:fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:raise TranslationError('已有翻译或写回任务，请稍后重试') from None
            yield

    def guard(self, item, libraries=None):
        path=Path(item.get('Path') or '')
        if item.get('Type') not in ('Episode','Movie') or path.suffix.lower()!='.strm':
            raise TranslationError('当前仅处理 CMS STRM 对应的电影和单集')
        if not path.is_absolute() or '..' in path.parts or not path.is_relative_to('/media/115'):
            raise TranslationError('不是可核实的 CMS STRM 文件')
        # The web worker may not have NAS filesystem permissions. Query Emby's
        # authenticated directory API without expanding container permissions.
        entries=self.api('GET','Environment/DirectoryContents',params={
            'Path':str(path.parent),'IncludeFiles':'true','IncludeDirectories':'false'})
        if not isinstance(entries,list):raise TranslationError('Emby 未返回可核实的源目录')
        found=[x for x in entries if x.get('Path')==str(path) and x.get('Type')=='File']
        if len(found)!=1:raise TranslationError('Emby 未确认源 STRM 文件存在')
        if any(x.get('Path')==str(path.with_suffix('.nfo')) for x in entries):
            raise TranslationError('源目录已有 NFO，跳过以免源资料回写覆盖')
        source_hash=None
        try:
            if path.stat().st_size>65536:raise TranslationError('STRM 文件大小异常')
            source_hash=hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError:
            # Native metadata updates never write STRM contents. Folder evidence,
            # metadata fingerprint and saver checks remain mandatory on fallback.
            pass
        if item.get('LockData') or set(item.get('LockedFields') or [])&{'Name','Overview'}:
            raise TranslationError('标题或简介已锁定，保留人工资料')
        forced=item.get('ForcedSortName') or ''
        if forced and forced != item.get('Name'):
            raise TranslationError('存在自定义或旧文件名排序，跳过原生保存可能带来的排序变化')
        matches=[]
        for lib in libraries if libraries is not None else self.libraries():
            if any(path.is_relative_to(x) for x in lib.get('Locations',[])):
                matches.append(lib)
        if len(matches)!=1:raise TranslationError('媒体库目录归属不唯一，暂不写回')
        lib=matches[0]
        if lib.get('LibraryOptions',{}).get('MetadataSavers') != []:
            raise TranslationError('该库启用了元数据文件保存器，暂不写回以保护源目录')
        if item.get('Type')=='Episode' and (not item.get('SeriesId') or item.get('ParentIndexNumber') is None or item.get('IndexNumber') is None):
            raise TranslationError('缺少季集或剧集标识')
        return {'path':str(path),'source_hash':source_hash,'source_entry_hash':digest(found[0]),'source_check':'emby-directory','library_id':str(lib['ItemId'])}

    def official(self,item,fields):
        key=cfg.get('tmdb_api_key')
        if not key:raise TranslationError('未配置 TMDB，无法先核对官方中文资料')
        kind=item['Type']
        root=self.item(item['SeriesId']) if kind=='Episode' else item
        tmdb=next((str(v) for k,v in (root.get('ProviderIds') or {}).items() if k.casefold()=='tmdb'),None)
        if not tmdb or not tmdb.isdigit():raise TranslationError('作品缺少可确认的 TMDB 标识')
        route=f'/tv/{tmdb}/season/{item["ParentIndexNumber"]}/episode/{item["IndexNumber"]}' if kind=='Episode' else f'/movie/{tmdb}'
        proxy=str(cfg.get('proxy_url') or '').strip()
        try:
            r=self.http.get('https://api.themoviedb.org/3'+route,params={'api_key':key,'language':'zh-CN'},
                            proxies={'http':proxy,'https':proxy} if proxy else None,
                            timeout=(5,20),allow_redirects=False)
            if r.status_code!=200:raise TranslationError('TMDB 中文资料查询失败（HTTP %s）'%r.status_code)
            data=r.json()
        except (requests.RequestException,ValueError):raise TranslationError('TMDB 暂时不可用，保留现状') from None
        if not isinstance(data,dict) or (kind=='Episode' and
           (data.get('season_number')!=item['ParentIndexNumber'] or data.get('episode_number')!=item['IndexNumber'])) or \
           (kind=='Movie' and str(data.get('id'))!=tmdb):
            raise TranslationError('TMDB 返回的作品或季集不匹配，保留现状')
        result={}
        for field in fields:
            value=data.get('overview') if field=='Overview' else data.get('name' if kind=='Episode' else 'title')
            if chinese(value) and not (field=='Name' and re.fullmatch(r'第\s*\d+\s*[集话話]',str(value))):result[field]=value
        context={'series':root.get('Name'),'tmdb':tmdb,'year':root.get('ProductionYear'),
                 'season':item.get('ParentIndexNumber'),'episode':item.get('IndexNumber')}
        return result,context

    def fingerprint(self,item):
        return digest({k:v for k,v in item.items() if k not in VOLATILE})

    def preview(self,iid):
        if self.store.unsettled(iid):raise TranslationError('此前写入尚需回查，保留现状')
        item=self.item(iid)
        fields={k:item[k] for k in ('Name','Overview') if item.get(k) and not chinese(item[k]) and
                (k=='Overview' or (item.get('Type')=='Episode' and self.settings()['translate_episode_titles']))}
        if not fields:raise TranslationError('没有需要翻译的外文内容；已有中文和空白简介均保留')
        original_guard=self.guard(item)
        official,context=self.official(item,fields)
        remaining={k:v for k,v in fields.items() if k not in official}
        if remaining:
            translated=self.translator().translate({'context':context,'fields':remaining})
        else:translated={'fields':{},'cache_hit':True,'source':'TMDB 官方中文','model':None}
        changes={**translated['fields'],**official}
        detail={'title':item['Name'],'original':fields,'translated':changes,'source':translated['source'],
                'official_fields':list(official),'cache_hit':translated['cache_hit'],'model':translated.get('model'),
                'guard':original_guard,'fingerprint':self.fingerprint(item),'before':{k:v for k,v in item.items() if k!='UserData'}}
        stage(detail,'preview')
        job_id=self.store.job(iid,'preview',detail)
        return self.public_job(self.store.get_job(job_id))

    @staticmethod
    def public_job(row,full=True):
        return public_record(row,full)

    def apply(self,job_id,automatic=False):
        row=self.store.get_job(job_id);d=row['detail'];iid=row['item_id']
        if row['status']=='applied':return self.public_job(row)
        if row['status']!='preview':raise TranslationError('该记录已提交或需人工回查，禁止重复写入')
        before=self.item(iid)
        if self.fingerprint(before)!=d['fingerprint'] or self.guard(before)!=d['guard']:
            raise TranslationError('预览后条目或 STRM 已变化，请重新预览')
        if any(str(s.get('NowPlayingItem',{}).get('Id'))==iid for s in self.api('GET','Sessions')):
            raise TranslationError('此条目正在播放，请稍后重试')
        if self.api('GET','System/Info').get('Version')!='4.10.2.0':
            raise TranslationError('当前 Emby 版本尚未验证元数据写回，请先完成单项兼容测试')
        settings=self.settings()
        if not self.enabled:raise TranslationError('翻译插件已停用')
        if 'Name' in d['translated']:
            if before.get('Type')!='Episode':raise TranslationError('仅允许翻译分集名称，电影片名和剧名保持原样')
            if not settings['translate_episode_titles']:raise TranslationError('集名翻译已关闭，请重新预览')
        if automatic and (not settings['auto_run'] or d['guard']['library_id'] not in settings['libraries']):
            raise TranslationError('自动翻译范围已变化，保留现状')
        body=copy.deepcopy(before)
        for key in SENSITIVE_DTO:body.pop(key,None)
        body.update(d['translated'])
        if 'Name' in d['translated'] and before.get('ForcedSortName')==before.get('Name'):
            body['ForcedSortName']=d['translated']['Name']
        stage(d,'submitted')
        self.store.job(iid,'submitted',d,job_id)
        try:
            self.api('POST','Items/'+iid,json=body)
            after=self.item(iid)
            d['audit']=capture_readback(before,after,d['translated'],VOLATILE)
            d['audit']['source_check']={
                'method':d['guard'].get('source_check'),
                'content_hash_checked':bool(d['guard'].get('source_hash'))}
            allowed=set(d['translated'])|VOLATILE
            if 'Name' in d['translated']:allowed|={'SortName','ForcedSortName'}
            changed=[k for k in set(before)|set(after) if k not in allowed and before.get(k)!=after.get(k)]
            d['audit']['source_guard_matches']=self.guard(after)==d['guard']
            ok=not changed and all(after.get(k)==v for k,v in d['translated'].items()) and d['audit']['source_guard_matches']
            if 'Name' in d['translated'] and before.get('ForcedSortName')==before.get('Name'):
                d['audit']['sort_matches']=after.get('ForcedSortName') in ('',None,d['translated']['Name'])
                ok=ok and d['audit']['sort_matches']
            d['message']='中文资料已写入并回读核对' if ok else '写回结果需人工回查；不会自动重试'
            d['unexpected_fields']=changed
            stage(d,'applied' if ok else 'review')
            self.store.job(iid,'applied' if ok else 'review',d,job_id)
            if not ok:raise TranslationError(d['message'])
        except TranslationError as exc:
            d['message']=str(exc)
            if not d.get('timeline') or d['timeline'][-1]['status']!='review':stage(d,'review')
            self.store.job(iid,'review',d,job_id)
            raise
        self.log(f'中文资料已核验：{before["Name"]}（条目 {iid}）',notify=False)
        return self.public_job(self.store.get_job(job_id))

    def on_enable(self):
        if self.thread and self.thread.is_alive():return
        self.stop.clear()
        self.thread=threading.Thread(target=self.loop,name='metadata-translate',daemon=True)
        self.thread.start()
    def on_disable(self):
        self.stop.set()
    def loop(self):
        while not self.stop.wait(60):
            try:
                s=self.settings()
                if s['auto_run'] and self.enabled:
                    with self.lock():self.batch(s)
            except Exception as exc:
                # Never include request URLs/keys or model response in shared logs.
                self.store.state('last_error',str(exc) if isinstance(exc,TranslationError) else type(exc).__name__)
    def batch(self,s):
        # Small, resumable pages; no full refresh or Emby scan is triggered.
        libs={str(x['ItemId']):x for x in self.libraries()}
        for lid in s['libraries']:
            if self.stop.is_set() or not self.enabled or not self.settings()['auto_run']:return
            if lid not in libs:continue
            cursor=self.store.state('cursor:'+lid) or 0
            data=self.api('GET','Items',params={'ParentId':lid,'Recursive':'true','IncludeItemTypes':'Movie,Episode',
                'Fields':'Overview,Path,ProviderIds','StartIndex':cursor,'Limit':25,'SortBy':'SortName','SortOrder':'Ascending'})
            processed=0
            for item in data.get('Items',[]):
                if self.stop.is_set() or not self.enabled or not self.settings()['auto_run'] or lid not in self.settings()['libraries']:return
                iid=str(item['Id']);signature=digest({'item':{k:item.get(k) for k in ('Id','Name','Overview','Path')},
                                                       'translate_episode_titles':s['translate_episode_titles']})
                prior=self.store.state('checked:'+iid)
                if prior and prior['signature']==signature and prior['next_check']>time.time():
                    cursor+=1;continue
                needs=bool(item.get('Overview') and not chinese(item['Overview'])) or (s['translate_episode_titles'] and item.get('Type')=='Episode' and item.get('Name') and not chinese(item['Name']))
                status='skipped'
                if needs:
                    p=None
                    try:
                        if self.store.unsettled(iid):
                            raise TranslationError('此前写入尚需回查，保留现状')
                        p=self.preview(iid)
                        self.apply(p['id'],automatic=True);status='applied'
                    except TranslationError as exc:
                        skipped={'title':item.get('Name'),'message':str(exc),
                            'related_job_id':p['id'] if p else None}
                        stage(skipped,'skipped')
                        self.store.job(iid,'skipped',skipped)
                    processed+=1
                self.store.state('checked:'+iid,{'signature':signature,'next_check':time.time()+86400})
                cursor+=1
                self.store.state('cursor:'+lid,cursor)
                if processed>=3:return
                if needs and self.stop.wait(3):return
            total=data.get('TotalRecordCount',cursor)
            self.store.state('cursor:'+lid,0 if cursor>=total or not data.get('Items') else cursor)

    def _routes(self):
        def active():
            if not self.enabled:raise HTTPException(409,'请先启用翻译插件')
        def guarded(fn):
            active()
            try:
                with self.lock():return fn()
            except TranslationError as e:raise HTTPException(409,str(e)) from None
        @self.router.get('/settings')
        def settings(user:CurrentUser=Depends(require_admin)):
            active()
            return {'config':self.settings(),'key_configured':bool(self._get_config().get('api_key')),
                    'libraries':[{'id':str(x['ItemId']),'name':x['Name']} for x in self.libraries()]}
        @self.router.post('/settings')
        async def save_settings(request:Request,user:CurrentUser=Depends(require_admin)):
            active()
            from app.plugins import save_plugin_config
            try:
                raw=await request.json()
                if not isinstance(raw,dict):raise TranslationError('配置格式无效')
                clean=self._encrypt_config_fields(raw)
                # Native save_plugin_config returns None even when successful.
                save_plugin_config(self.id,clean)
                if self._get_config()!=clean:raise TranslationError('配置保存后回读不一致')
                return {'success':True}
            except TranslationError as e:raise HTTPException(422,str(e)) from None
        @self.router.post('/test')
        def test(user:CurrentUser=Depends(require_admin)):
            def run():
                t=self.translator();models=t.models()
                if t.settings['model'] not in models:raise TranslationError('AxonHub 当前未提供所选模型')
                result=t.translate({'context':{'purpose':'连接测试'},'fields':{'Overview':'A doctor helps a patient.'}})
                return {'success':True,'model':t.settings['model'],'text':result['fields']['Overview'],'cache_hit':result['cache_hit'],
                        'models':[x for x in models if 'minimax' in x.casefold()]}
            return guarded(run)
        @self.router.post('/preview/{item_id}')
        def preview(item_id:str,user:CurrentUser=Depends(require_admin)):
            return guarded(lambda:self.preview(item_id))
        @self.router.post('/apply/{job_id}')
        def apply(job_id:int,user:CurrentUser=Depends(require_admin)):
            return guarded(lambda:self.apply(job_id))
        @self.router.get('/history')
        def history(limit:int=25,before:int=0,snapshot:int=0,status:str='',query:str='',user:CurrentUser=Depends(require_admin)):
            active()
            try:data=self.store.history(limit,before,snapshot,status,query.strip())
            except TranslationError as exc:raise HTTPException(422,str(exc)) from None
            return {**data,'items':[self.public_job(x,full=False) for x in data['items']],
                    'last_error':self.store.state('last_error')}
        @self.router.get('/history/{job_id}')
        def history_detail(job_id:int,user:CurrentUser=Depends(require_admin)):
            active()
            try:return self.public_job(self.store.get_job(job_id))
            except TranslationError as exc:raise HTTPException(404,str(exc)) from None

plugin = MetadataTranslatePlugin()
