"""Read-only 115 share inventory gate for automatic single-season transfers."""
import re
import asyncio
from pathlib import PurePosixPath
VIDEO = {'.mkv','.mp4','.avi','.ts','.m2ts','.mov','.wmv','.mpg','.mpeg','.iso','.vob','.strm'}
ARCHIVE = {'.zip','.rar','.7z','.tar','.gz'}
AUXILIARY_ARCHIVE_MARKERS = ('刮削', '元数据', 'metadata', 'meta-data', 'nfo')
UNSUPPORTED_VIDEO_CONTAINERS = {'.iso','.vob','.strm'}
SHARE_SNAPSHOT_RETRY_DELAYS = (0.5, 1.0, 2.0, 4.0, 6.0, 10.0, 15.0)
DEFINITIVE_SHARE_ERROR_MARKERS = (
    '密码错误', '提取码错误', '访问码错误', '分享失效', '分享不存在',
    '请输入访问码', '需要访问码', '已取消', '违规', '封禁',
    'invalid password', 'not found',
)

def is_auxiliary_archive(path):
    item = PurePosixPath(path)
    if item.suffix.lower() not in ARCHIVE:
        return False
    name = item.name.casefold()
    return any(marker in name for marker in AUXILIARY_ARCHIVE_MARKERS)

def unsupported_verification_entries(paths):
    entries = []
    for path in paths:
        suffix = PurePosixPath(path).suffix.lower()
        if suffix in UNSUPPORTED_VIDEO_CONTAINERS:
            entries.append(path)
        elif suffix in ARCHIVE and not is_auxiliary_archive(path):
            entries.append(path)
    return entries


def _share_snapshot_state_ok(response):
    if not isinstance(response, dict):
        return False
    state = response.get('state')
    return state is True or state == 1 or str(state or '').strip().lower() in {'true', '1', 'success'}


def _share_snapshot_error_is_definitive(response):
    if not isinstance(response, dict):
        return False
    text = ' '.join(
        str(response.get(key) or '')
        for key in ('error', 'error_msg', 'message', 'msg')
    ).casefold()
    return any(marker in text for marker in DEFINITIVE_SHARE_ERROR_MARKERS)


async def _read_share_snapshot(client, share, code, cid, offset):
    for attempt in range(len(SHARE_SNAPSHOT_RETRY_DELAYS) + 1):
        try:
            response = await client.get_share_snap(share, code, cid=cid, offset=offset, limit=100)
        except Exception:
            response = None
        if _share_snapshot_state_ok(response):
            return response
        if _share_snapshot_error_is_definitive(response):
            break
        if attempt < len(SHARE_SNAPSHOT_RETRY_DELAYS):
            await asyncio.sleep(SHARE_SNAPSHOT_RETRY_DELAYS[attempt])
    raise ValueError('文件预览读取失败')


def verify_inventory(paths, season, expected):
    if expected <= 0 or expected > 1000:
        return False, '目标季总集数未知，不能自动确认整季'
    episodes=set()
    for path in paths:
        suffix=PurePosixPath(path).suffix.lower()
        if suffix in ARCHIVE:
            if is_auxiliary_archive(path):
                continue
            return False, '包含无法核验集数的压缩包'
        if suffix not in VIDEO:
            continue
        from overlay.refiner_engine.routers.gaps import _explicit_title_seasons, _season_episode_from_text
        seasons=_explicit_title_seasons(path)
        if seasons != {season}:
            return False, '视频包含其他季或季号无法确认'
        if suffix in {'.iso','.vob','.strm'}:
            return False, '视频封装或链接不能逐集确认'
        # Require one unambiguous episode per video; multi-episode files stay manual.
        if (
            re.search(r'(?:e|ep)\d+\s*[-~至到]\s*(?:e|ep)\d+', path, re.I)
            or re.search(r'第\s*\d+\s*[-~至到]\s*\d+\s*集', path)
        ):
            return False, '合并集文件需要人工核验'
        file_season, episode=_season_episode_from_text(PurePosixPath(path).name,season)
        if file_season != season or episode <= 0:
            return False, '视频集号无法确认'
        episodes.add(episode)
    if episodes != set(range(1,expected+1)):
        return False, f'文件集号未完整覆盖目标季 1–{expected} 集'
    return True, f'文件预览已验证 S{season:02d} 完整 {expected} 集，且仅含该季'

async def read_inventory(client, share, code):
    paths=[]; visited=set(); file_count=0
    async def walk(cid='0',prefix='',depth=0):
        nonlocal file_count
        if depth > 12 or cid in visited:
            raise ValueError('目录过深或目录循环')
        visited.add(cid)
        offset=0
        while True:
            r=await _read_share_snapshot(client,share,code,cid,offset)
            data=r.get('data') or {}; rows=data.get('list'); count=data.get('count')
            if not isinstance(rows,list) or count is None:
                raise ValueError('预览分页信息不完整')
            count=int(count)
            if count>5000 or (not rows and offset<count):
                raise ValueError('文件列表不完整或超出上限')
            for item in rows:
                name=str(item.get('n') or item.get('name') or '').strip()
                if not name or '/' in name or name in {'.','..'}:
                    raise ValueError('文件名无法核验')
                path=prefix+'/'+name
                folder=str(item.get('fc','1'))=='0' or bool(item.get('cid') and not item.get('fid'))
                if folder:
                    child=str(item.get('cid') or '')
                    if not child:raise ValueError('目录标识缺失')
                    await walk(child,path,depth+1)
                else:
                    paths.append(path); file_count+=1
                    if file_count>10000:raise ValueError('文件数量超出上限')
            offset+=len(rows)
            if offset>=count:break
    await walk()
    return paths

async def preview_candidate(result, season, expected):
    from overlay.refiner_engine.services.cloud115 import Cloud115Client
    from overlay.refiner_engine.routers.gaps import _iter_text_values
    client=Cloud115Client()
    try:
        shares={}
        for text in _iter_text_values(result):
            parsed=client.extract_share_code(text)
            if parsed and parsed.get('share_code'):
                shares[parsed['share_code']]=parsed.get('receive_code') or ''
        if len(shares)!=1:
            return False, '没有可预览的唯一 115 分享链接，等待文件核验'
        share,code=next(iter(shares.items()))
        paths=await asyncio.wait_for(read_inventory(client,share,code),timeout=60)
        return verify_inventory(paths,season,expected)
    except Exception:
        return False, '文件预览失败或不完整，禁止自动转存'
    finally:
        await client.close()
