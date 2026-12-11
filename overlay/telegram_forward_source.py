"""Read public Telegram channel previews as FCloudPan resource sources.

No Telegram login, bot token, private-channel access, or message sending is used.
A post must contain one unambiguous TMDB identity before it can be published.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import re
from html.parser import HTMLParser
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

DEFAULT_CHANNEL_TEXT = "https://t.me/QukanMovie\nhttps://t.me/Lsp115"
MAX_CHANNELS = 20
MAX_BODY = 4_000_000
USERNAME = re.compile(r'[A-Za-z][A-Za-z0-9_]{4,31}')
URL = re.compile(r'https?://[^\s<>"\u201c\u201d\u2018\u2019]+', re.I)
SUPPORTED_DISKS = {'115', '123', '夸克', '阿里', '百度', '迅雷', '光鸭'}
TMDB_HOSTS = {'themoviedb.org', 'www.themoviedb.org', 'tmdb.org', 'www.tmdb.org'}
VOID_TAGS = {'area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input', 'link', 'meta', 'param', 'source', 'track', 'wbr'}


def normalize_channels(value) -> list[str]:
    """Accept public @names and channel URLs; reject invitations and arbitrary hosts."""
    if value is None or value == '':
        return []
    if isinstance(value, str):
        if len(value) > 8000:
            raise ValueError('Telegram 频道配置过长')
        entries = re.split(r'[,，;；\r\n]+', value)
    elif isinstance(value, (list, tuple)):
        entries = value
    else:
        raise ValueError('Telegram 频道应为每行一个的文本或列表')
    result = []
    for entry in entries:
        if not isinstance(entry, str):
            raise ValueError('Telegram 频道必须是用户名或公开频道链接')
        entry = entry.strip()
        if not entry:
            continue
        if re.match(r'^(?:t\.me|telegram\.me)/', entry, re.I):
            entry = 'https://' + entry
        if '://' in entry:
            parsed = urlparse(entry)
            try:
                valid = (parsed.scheme in {'https', 'http'} and
                         parsed.hostname in {'t.me', 'telegram.me', 'www.t.me'} and
                         not parsed.username and not parsed.password and parsed.port is None and
                         not parsed.query and not parsed.fragment and not parsed.params)
            except ValueError:
                valid = False
            parts = parsed.path.strip('/').split('/')
            if parts[:1] == ['s']:
                parts = parts[1:]
            if not valid or len(parts) != 1:
                raise ValueError('请输入公开频道主页，不支持邀请链接、私密频道或消息链接')
            entry = parts[0]
        elif entry.startswith('@'):
            entry = entry[1:]
        if not USERNAME.fullmatch(entry) or entry.lower() in {'joinchat', 'share', 'proxy', 'login', 'addstickers'}:
            raise ValueError('Telegram 频道用户名无效；请填写 @频道名或 https://t.me/频道名')
        entry = entry.lower()
        if entry not in result:
            result.append(entry)
        if len(result) > MAX_CHANNELS:
            raise ValueError(f'Telegram 频道最多配置 {MAX_CHANNELS} 个')
    return result


class PreviewParser(HTMLParser):
    """Collect only visible post text/links, never scripts or channel chrome."""
    def __init__(self, channel):
        super().__init__(convert_charrefs=True)
        self.channel = channel
        self.stack = []
        self.current = None
        self.root_depth = None
        self.text_depth = None
        self.hidden_depth = None
        self.messages = []

    def append(self, text):
        if self.current is not None and self.current['length'] < 32_000:
            text = text[:32_000 - self.current['length']]
            self.current['chunks'].append(text)
            self.current['length'] += len(text)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag not in VOID_TAGS:
            self.stack.append(tag)
        classes = (attrs.get('class') or '').split()
        if 'tgme_widget_message' in classes and self.current is None:
            post = attrs.get('data-post') or ''
            match = re.fullmatch(r'([A-Za-z][A-Za-z0-9_]{4,31})/([1-9]\d*)', post)
            if match and match[1].lower() == self.channel:
                self.current = {'id': int(match[2]), 'chunks': [], 'links': [], 'length': 0, 'published_at': 0.0}
                self.root_depth = len(self.stack)
        if self.current is None:
            return
        if tag in {'script', 'style'}:
            self.hidden_depth = len(self.stack)
        if 'tgme_widget_message_text' in classes:
            self.text_depth = len(self.stack)
        if self.text_depth is not None and self.hidden_depth is None:
            if tag == 'br':
                self.append('\n')
            elif tag in {'div', 'p'}:
                self.append('\n')
            elif tag == 'a' and attrs.get('href') and len(self.current['links']) < 200:
                self.current['links'].append((attrs['href'], self.current['length']))
        if tag == 'time' and attrs.get('datetime'):
            try:
                stamp = dt.datetime.fromisoformat(attrs['datetime'].replace('Z', '+00:00'))
                self.current['published_at'] = stamp.replace(tzinfo=dt.timezone.utc).timestamp() if stamp.tzinfo is None else stamp.timestamp()
            except (ValueError, OverflowError):
                pass

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in VOID_TAGS:
            self.handle_endtag(tag)

    def handle_data(self, data):
        if self.text_depth is not None and self.hidden_depth is None:
            self.append(data)

    def handle_endtag(self, tag):
        if tag not in self.stack:
            return
        index = len(self.stack) - 1 - self.stack[::-1].index(tag)
        self.stack = self.stack[:index]
        if self.hidden_depth is not None and len(self.stack) < self.hidden_depth:
            self.hidden_depth = None
        if self.text_depth is not None and len(self.stack) < self.text_depth:
            self.text_depth = None
        if self.current is not None and len(self.stack) < self.root_depth:
            self.current['text'] = ''.join(self.current.pop('chunks'))
            self.current.pop('length')
            if len(self.messages) < 200:
                self.messages.append(self.current)
            self.current = None
            self.root_depth = self.text_depth = self.hidden_depth = None


def parse_messages(body: bytes, channel: str) -> list[dict]:
    if not isinstance(body, bytes) or len(body) > MAX_BODY:
        raise ValueError('Telegram 页面内容超过读取上限或格式无效')
    parser = PreviewParser(channel)
    parser.feed(body.decode('utf-8', errors='replace'))
    parser.close()
    from .telegram_telegraph import buttons_from_html
    buttons = buttons_from_html(body, channel)
    messages = sorted({row['id']: row for row in parser.messages}.values(), key=lambda x: x['id'], reverse=True)
    for message in messages:
        message['buttons'] = buttons.get(message['id'], [])
    return messages


def resource_items(messages: list[dict], channel: str) -> list[dict]:
    from .re0_to_fcloudpan_plugin import disk_info_of, extract_pwd, ResourceParser
    result = []
    for message in messages:
        text = message['text']
        links = list(message['links']) + [(m[0], m.start()) for m in URL.finditer(text)]
        links = [(u.rstrip("'.,;!，。；！)）]】"), pos) for u, pos in links]
        identities = set()
        shares = {}
        for url, pos in links:
            try:
                parsed = urlparse(url)
                if parsed.scheme not in {'https', 'http'} or parsed.username or parsed.password:
                    continue
                match = re.match(r'^/(movie|tv)/([1-9]\d*)(?:[-/]|$)', parsed.path)
                if parsed.hostname in TMDB_HOSTS and parsed.port is None and match:
                    identities.add((match[1], int(match[2])))
                disk = disk_info_of(url)
                if disk and disk['source'] in SUPPORTED_DISKS:
                    shares.setdefault(url, pos)
            except ValueError:
                continue
        if not shares:
            continue
        lines = [x.strip() for x in text.splitlines() if x.strip()]
        named = [re.sub(r'^[#\s]*(?:名称|片名|资源名称)\s*[:：]\s*', '', x) for x in lines if re.match(r'^[#\s]*(?:名称|片名|资源名称)\s*[:：]', x)]
        title = (named or [x for x in lines if not x.startswith(('https://', 'http://'))] or [f'@{channel} 消息 {message["id"]}'])[0][:240]
        ordered = sorted(shares.items(), key=lambda x: x[1])
        for index, (url, position) in enumerate(ordered[:20]):
            end = ordered[index + 1][1] if index + 1 < len(ordered) else len(text)
            context = text if len(ordered) == 1 else text[position:end]
            item = {'source': 'telegram', 'channel': channel,
                    'guid': f'{channel}/{message["id"]}/' + hashlib.sha256(url.encode()).hexdigest()[:20],
                    'title': title, 'resource_name': title, 'link': f'https://t.me/{channel}/{message["id"]}',
                    'published_at': message['published_at'], 'share_url': url,
                    'access_code': extract_pwd(url, context), 'parsed': ResourceParser.parse(title)}
            item['identity_status'] = 'explicit' if len(identities) == 1 else 'needs_search' if not identities else 'ambiguous'
            if len(identities) == 1:
                item['media_type'], item['tmdb_id'] = next(iter(identities))
            else:
                item['review_reason'] = ('频道消息未提供唯一 TMDB 电影/剧集链接' if not identities else '频道消息含多个 TMDB 身份，需人工确认资源归属')
            if message.get('external_identity_conflict'):
                item['identity_status'] = 'ambiguous'
                item['review_reason'] = message['external_identity_conflict']
            if message.get('telegraph_pages'):
                item['source_pages'] = [page['url'] for page in message['telegraph_pages']]
            result.append(item)
    return result


def validate_preview_url(url: str) -> None:
    parsed = urlparse(url)
    try:
        valid = (parsed.scheme == 'https' and parsed.hostname == 't.me' and
                 parsed.port is None and not parsed.username and not parsed.password and
                 not parsed.fragment and not parsed.params and
                 re.fullmatch(r'/s/[A-Za-z][A-Za-z0-9_]{4,31}', parsed.path) and
                 (not parsed.query or re.fullmatch(r'before=[1-9]\d*', parsed.query)))
    except ValueError:
        valid = False
    if not valid:
        raise ValueError('频道没有可公开读取的预览，或跳转到了不允许的地址')


class PublicPreviewRedirect(HTTPRedirectHandler):
    max_redirections = 3

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        validate_preview_url(newurl)
        if urlparse(req.full_url).path.lower() != urlparse(newurl).path.lower():
            raise ValueError('频道预览跳转到另一频道，已停止读取')
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def read_public_page(url: str, proxy: str = '') -> bytes:
    validate_preview_url(url)
    handlers = [PublicPreviewRedirect()]
    if proxy:
        handlers.append(ProxyHandler({'http': proxy, 'https': proxy}))
    opener = build_opener(*handlers)
    request = Request(url, headers={'User-Agent': 'Mozilla/5.0 EmbyPulse-TelegramSource/1.0', 'Accept': 'text/html'})
    try:
        with opener.open(request, timeout=20) as response:
            validate_preview_url(response.geturl())
            content_type = response.headers.get_content_type()
            if content_type != 'text/html':
                raise ValueError('Telegram 未返回公开频道网页')
            body = response.read(MAX_BODY + 1)
            if len(body) > MAX_BODY:
                raise ValueError('Telegram 页面内容超过读取上限')
            return body
    except HTTPError as exc:
        raise ValueError('Telegram 频道读取失败：HTTP ' + str(exc.code)) from None
    except (URLError, OSError) as exc:
        # Proxy authentication details and full outbound URLs must not enter logs.
        raise ValueError('Telegram 网络读取失败（' + type(exc).__name__ + '），请检查现有代理设置') from None


async def read_channel(channel: str, limit: int = 20, proxy: str = '', fetch_page=None,
                       min_id: int = 0, enrich: bool = True) -> dict:
    channel = normalize_channels(channel)[0]
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 100:
        raise ValueError('单频道读取数量必须是 1–100 的整数')
    if isinstance(min_id, bool) or not isinstance(min_id, int) or min_id < 0:
        raise ValueError('读取下限必须是非负整数')
    messages = {}
    before = None
    for _ in range(5):
        url = f'https://t.me/s/{channel}' + (f'?before={before}' if before else '')
        body = await fetch_page(url) if fetch_page else await asyncio.to_thread(read_public_page, url, proxy)
        page = parse_messages(body, channel)
        if not page:
            if not messages:
                raise ValueError('未读到公开频道消息：频道可能不存在、为空、受限或不提供网页预览')
            break
        prior = len(messages)
        messages.update({row['id']: row for row in page})
        oldest = min(row['id'] for row in page)
        if min_id and oldest <= min_id:
            break
        if len(messages) >= limit or len(messages) == prior:
            break
        if before is not None and oldest >= before:
            break
        before = oldest
    pool = sorted(messages.values(), key=lambda x: x['id'], reverse=True)
    if min_id:
        pool = [row for row in pool if row['id'] > min_id]
    selected = pool[:limit]
    if enrich:
        from .telegram_telegraph import enrich_messages
        selected = await enrich_messages(selected, proxy=proxy)
    return {'channel': channel, 'scanned': len(selected), 'items': resource_items(selected, channel),
            'last_id': max((row['id'] for row in selected), default=0),
            'deferred': [{'id': row['id'], 'text': (row.get('text') or '')[:300],
                          'errors': [str(e.get('error') or '') for e in row.get('telegraph_errors') or []]}
                         for row in selected if row.get('telegraph_incomplete')],
            'telegraph_pages': len({page['url'] for message in selected for page in message.get('telegraph_pages',[])}),
            'unsupported_messages': sum(bool(message.get('unsupported_protocols')) for message in selected)}
