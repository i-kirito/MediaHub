"""Read resource buttons and public Telegraph pages, without following arbitrary links."""
from __future__ import annotations
import asyncio
from collections import OrderedDict
from copy import deepcopy
from html.parser import HTMLParser
import json
import re
import time
import unicodedata
from urllib.parse import urlparse, unquote, quote
from urllib.error import HTTPError, URLError
from urllib.request import Request, build_opener, ProxyHandler, HTTPRedirectHandler

CACHE = OrderedDict()
MAX_BODY = 1_000_000
FETCH_ATTEMPTS = 3
FETCH_BACKOFF = (0.5, 1.5)
TRANSIENT_HTTP = {408, 425, 429, 500, 502, 503, 504}
VOID = {'area','base','br','col','embed','hr','img','input','link','meta','param','source','track','wbr'}
LABELS = ('查看资源','资源链接','下载资源')

class ButtonParser(HTMLParser):
    def __init__(self, channel):
        super().__init__(convert_charrefs=True)
        self.channel=channel.lower(); self.stack=[]; self.result={}
        self.wrap=self.keyboard=self.anchor=self.hidden=None
        self.post=None; self.buttons=[]; self.url=''; self.label=[]
    def handle_starttag(self,tag,attrs):
        attrs=dict(attrs)
        if tag not in VOID:self.stack.append(tag)
        classes=(attrs.get('class') or '').split()
        if 'tgme_widget_message_wrap' in classes and self.wrap is None:
            self.wrap=len(self.stack);self.post=None;self.buttons=[]
        if self.wrap is None:return
        if 'tgme_widget_message' in classes:
            m=re.fullmatch(r'([A-Za-z][A-Za-z0-9_]{4,31})/([1-9]\d*)',attrs.get('data-post',''))
            self.post=int(m[2]) if m and m[1].lower()==self.channel else None
        if tag in {'script','style'}:self.hidden=len(self.stack)
        if 'tgme_widget_message_inline_keyboard' in classes:self.keyboard=len(self.stack)
        if tag=='a' and self.keyboard is not None and self.hidden is None and attrs.get('href'):
            self.anchor=len(self.stack);self.url=attrs['href'][:2048];self.label=[]
    def handle_data(self,text):
        if self.anchor is not None and self.hidden is None and sum(map(len,self.label))<256:self.label.append(text[:256])
    def handle_endtag(self,tag):
        if tag not in self.stack:return
        index=len(self.stack)-1-self.stack[::-1].index(tag);self.stack=self.stack[:index];depth=len(self.stack)
        if self.anchor is not None and depth<self.anchor:
            if len(self.buttons)<32:self.buttons.append({'text':''.join(self.label).strip(),'url':self.url})
            self.anchor=None
        if self.keyboard is not None and depth<self.keyboard:self.keyboard=None
        if self.hidden is not None and depth<self.hidden:self.hidden=None
        if self.wrap is not None and depth<self.wrap:
            if self.post is not None:self.result[self.post]=self.buttons
            self.wrap=self.keyboard=self.anchor=self.hidden=None;self.post=None;self.buttons=[]
    def handle_startendtag(self,tag,attrs):
        self.handle_starttag(tag,attrs)
        if tag not in VOID:self.handle_endtag(tag)

def buttons_from_html(body,channel):
    p=ButtonParser(channel);p.feed(body.decode('utf-8',errors='replace'));p.close();return p.result

def canonical_url(url):
    if not isinstance(url,str) or len(url)>2048 or any(ord(c)<32 for c in url):raise ValueError('Telegraph 地址格式无效')
    p=urlparse(url)
    try:
        valid=(p.scheme=='https' and p.hostname=='telegra.ph' and p.port is None and not p.username and not p.password and not p.query and not p.fragment and not p.params)
        path=unquote(p.path,errors='strict')
    except (ValueError,UnicodeError):valid=False;path=''
    if not valid or not re.fullmatch(r'/[^\x00-\x20/\\?#%]{1,512}',path):raise ValueError('仅允许 Telegraph 单篇公开文章')
    return 'https://telegra.ph/'+quote(path[1:],safe='-')

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,req,fp,code,msg,headers,newurl):raise ValueError('Telegraph 重定向已拒绝')

def flatten(nodes):
    if not isinstance(nodes,list):raise ValueError('Telegraph 内容格式无效')
    chunks=[];links=[];count=0;length=0
    def append(text):
        nonlocal length
        length+=len(text)
        if length>120000:raise ValueError('Telegraph 文本过长')
        chunks.append(text)
    def walk(n,depth=0):
        nonlocal count
        count+=1
        if count>4096 or depth>32:raise ValueError('Telegraph 节点超过上限')
        if isinstance(n,str):append(n);return
        if not isinstance(n,dict):raise ValueError('Telegraph 节点格式无效')
        tag=n.get('tag','')
        if tag in {'script','style','iframe','img','video'}:return
        if tag in {'p','h3','h4','li','pre','blockquote','br','hr'}:append('\n')
        attrs=n.get('attrs') or {}
        if tag=='a' and isinstance(attrs,dict) and isinstance(attrs.get('href'),str):
            if len(links)>=512 or len(attrs['href'])>4096:raise ValueError('Telegraph 链接超过上限')
            links.append((attrs['href'],length))
        children=n.get('children',[])
        if not isinstance(children,list):raise ValueError('Telegraph 子节点格式无效')
        for c in children:walk(c,depth+1)
    for n in nodes:walk(n)
    return ''.join(chunks),links

def validate_page(page):
    if not isinstance(page,dict) or not isinstance(page.get('title'),str) or not 1<=len(page['title'])<=256:raise ValueError('Telegraph 标题格式无效')
    return flatten(page.get('content'))

def mask_url(url):
    parsed=urlparse(url);path=parsed.path.lstrip('/')
    return parsed.scheme+'://'+parsed.netloc+'/'+(path[:6]+'…' if len(path)>7 else path)

def is_transient(exc):
    if isinstance(exc,HTTPError):return exc.code in TRANSIENT_HTTP
    return isinstance(exc,(URLError,TimeoutError,ConnectionError,OSError,json.JSONDecodeError))

def fetch_once(endpoint,proxy=''):
    handlers=[NoRedirect()]
    if proxy:handlers.append(ProxyHandler({'http':proxy,'https':proxy}))
    with build_opener(*handlers).open(Request(endpoint,headers={'Accept':'application/json','User-Agent':'EmbyPulse-Telegraph/1.0'}),timeout=20) as response:
        if response.geturl()!=endpoint:raise ValueError('Telegraph 返回地址不一致')
        raw=response.read(MAX_BODY+1)
        if len(raw)>MAX_BODY:raise ValueError('Telegraph 响应过大')
        data=json.loads(raw)
    if not isinstance(data,dict) or data.get('ok') is not True:raise ValueError('Telegraph 页面读取失败')
    page=data.get('result');validate_page(page)
    return page

def fetch_article(url,proxy=''):
    canonical=canonical_url(url)
    endpoint='https://api.telegra.ph/getPage/'+urlparse(canonical).path.lstrip('/')+'?return_content=true'
    last=None
    for attempt in range(FETCH_ATTEMPTS):
        if attempt:time.sleep(FETCH_BACKOFF[min(attempt,len(FETCH_BACKOFF))-1])
        try:
            page=fetch_once(endpoint,proxy)
            if canonical_url('https://telegra.ph/'+str(page.get('path','')))!=canonical:raise ValueError('Telegraph 返回页面不一致')
            return page
        except Exception as exc:
            last=exc
            if not is_transient(exc):break
    detail='，'.join(x for x in (mask_url(canonical),str(last)[:200]) if x)
    raise RuntimeError('Telegraph 二级页读取失败（'+type(last).__name__+'，'+detail+'），保留游标稍后重试') from None

def heading(text):
    lines=[x.strip() for x in str(text).splitlines() if x.strip()]
    title=unicodedata.normalize('NFKC',lines[0] if lines else '')
    title=re.sub(r'^[^\w]*(?:(?:片名|名称|资源名称)\s*[:：]\s*)?','',title)
    title=re.split(r'\((?:18|19|20)\d{2}\)|\s+S\d+(?:E\d+)?\b',title,maxsplit=1,flags=re.I)[0]
    return ''.join(c for c in title.casefold() if c.isalnum())

def resource_buttons(message):
    for b in message.get('buttons',[]):
        if isinstance(b,dict) and isinstance(b.get('text'),str) and isinstance(b.get('url'),str) and any(x in b['text'] for x in LABELS):yield b['url']

async def enrich_messages(messages,proxy='',fetch_page=None):
    from .re0_to_fcloudpan_plugin import disk_info_of
    targets=OrderedDict()
    for m in messages:
        for url in resource_buttons(m):
            if urlparse(url).hostname=='telegra.ph':targets[canonical_url(url)]=None
    if len(targets)>100:raise RuntimeError('二级页数量超过本次读取上限')
    semaphore=asyncio.Semaphore(3)
    async def get(url):
        async with semaphore:
            key=(url,proxy);now=time.monotonic();cached=CACHE.get(key)
            if cached and now-cached[0]<300:
                CACHE.move_to_end(key);return url,deepcopy(cached[1])
            page=await fetch_page(url) if fetch_page else await asyncio.to_thread(fetch_article,url,proxy)
            validate_page(page);CACHE[key]=(time.monotonic(),deepcopy(page));CACHE.move_to_end(key)
            while len(CACHE)>128:CACHE.popitem(last=False)
            return url,page
    pages={};failures={}
    if targets:
        outcomes=await asyncio.gather(*(get(url) for url in targets),return_exceptions=True)
        for url,outcome in zip(targets,outcomes):
            if isinstance(outcome,BaseException):
                failures[url]=(type(outcome).__name__+': '+str(outcome))[:300]
            else:
                pages[outcome[0]]=outcome[1]
    if failures and not pages:
        url,error=sorted(failures.items())[0]
        raise RuntimeError('Telegraph 二级页整批读取失败（'+str(len(failures))+' 篇，例如 '+url+'：'+error+'）')
    result=deepcopy(messages)
    for m in result:
        m.setdefault('links',[]);seen=set();original_heading=heading(m.get('text',''))
        for url in resource_buttons(m):
            if disk_info_of(url):m['links'].append((url,0));continue
            if urlparse(url).hostname!='telegra.ph':continue
            canonical=canonical_url(url)
            if canonical in seen:continue
            seen.add(canonical)
            if canonical in failures:
                m.setdefault('telegraph_errors',[]).append({'url':canonical,'error':failures[canonical]})
                m['telegraph_incomplete']=True
                continue
            page=pages[canonical];text,links=validate_page(page)
            if not original_heading or original_heading!=heading(page['title']):m['external_identity_conflict']='Telegraph 文章标题与频道帖子不一致，需人工确认归属'
            prefix='\n'+page['title']+'\n';offset=len(m.get('text',''))+len(prefix)
            m['text']=m.get('text','')+prefix+text;m['links'].extend((u,offset+p) for u,p in links)
            m.setdefault('telegraph_pages',[]).append({'url':canonical,'title':page['title']})
        all_text=m.get('text','')+'\n'+'\n'.join(str(u) for u,_ in m['links'])
        m['unsupported_protocols']=[name for name,pattern in [('ed2k',r'ed2k://'),('magnet',r'magnet:\?')] if re.search(pattern,all_text,re.I)]
    return result

def requeue_telegraph_channel(store,config):
    if not config.get('enabled') or 'lsp115' not in config.get('channels',[]):return 0
    with store.db() as c:
        c.execute('CREATE TABLE IF NOT EXISTS studio_tg_source_migrations(name TEXT PRIMARY KEY,applied_at REAL,affected INTEGER)');c.commit();c.execute('BEGIN IMMEDIATE')
        key='lsp115_telegraph_buttons_v1'
        if c.execute('SELECT 1 FROM studio_tg_source_migrations WHERE name=?',(key,)).fetchone():return 0
        changed=c.execute("UPDATE studio_tg_channels SET initialized=0,scan_head=0,scan_floor=0,before_id=NULL,next_poll=0,error='' WHERE channel='lsp115'").rowcount
        c.execute('INSERT INTO studio_tg_source_migrations VALUES(?,?,?)',(key,time.time(),changed));return changed
