"""Read missing notification metadata without altering the Emby library."""
import json
import logging
import subprocess
import requests
import io
import time
from urllib.parse import quote, urlsplit
from PIL import Image

log = logging.getLogger(__name__)

def enrich(cfg, item, probe=False):
    result = dict(item)
    try:
        r = _notification_get(str(cfg.get('emby_host')).rstrip('/') + '/emby/Items', item_id=str(item['Id']), operation='metadata', params={
            'api_key': cfg.get('emby_api_key'), 'Ids': str(item['Id']),
            'Fields': 'MediaSources,MediaStreams,Overview,ProviderIds,CommunityRating,ProductionYear,Genres,ProductionLocations,Studios,Tags,Path',
        })
        r.raise_for_status()
        for key, value in next(iter(r.json().get('Items', [])), {}).items():
            if value not in (None, '', [], {}): result[key] = value
        if not result.get('CommunityRating') and result.get('Type') in ('Movie', 'Series'):
            tmdb = result.get('ProviderIds', {}).get('Tmdb')
            if tmdb and cfg.get('tmdb_api_key'):
                kind = 'movie' if result['Type'] == 'Movie' else 'tv'
                r = requests.get(f'https://api.themoviedb.org/3/{kind}/{tmdb}', params={
                    'api_key': cfg.get('tmdb_api_key'), 'language': 'zh-CN'}, timeout=10,
                    proxies=({'http': cfg.get('proxy_url'), 'https': cfg.get('proxy_url')} if cfg.get('proxy_url') else None))
                r.raise_for_status()
                data = r.json()
                if data.get('vote_count', 0) > 0 and data.get('vote_average'):
                    result['CommunityRating'] = round(data['vote_average'], 1)
        sources = result.get('MediaSources') or []
        if probe and sources and not result.get('MediaStreams') and not sources[0].get('MediaStreams'):
            path = sources[0].get('Path', '')
            if path.startswith(('http://', 'https://')):
                p = subprocess.run(['/workspace/overlay/ffprobe', '-v', 'error', '-rw_timeout', '15000000',
                    '-show_streams', '-of', 'json', path], capture_output=True, timeout=25, check=True)
                streams = []
                for s in json.loads(p.stdout).get('streams', []):
                    if s.get('codec_type') not in ('video', 'audio'): continue
                    streams.append({'Type': s['codec_type'].title(), 'Codec': s.get('codec_name'),
                        'Width': s.get('width'), 'Height': s.get('height'), 'BitRate': s.get('bit_rate')})
                if streams:
                    result['MediaStreams'] = streams
                    result['MediaSources'] = [dict(sources[0], MediaStreams=streams), *sources[1:]]
    except Exception as exc:
        log.warning('Notification metadata item=%s failed=%s', item.get('Id'), type(exc).__name__)
    return result

QUALITY = {}

def remember_quality(item, *ids):
    streams = item.get('MediaStreams') or (item.get('MediaSources') or [{}])[0].get('MediaStreams') or []
    video = next((s for s in streams if s.get('Type') == 'Video'), {})
    if not video.get('Height'): return
    audio = next((s for s in streams if s.get('Type') == 'Audio'), {})
    height = video['Height']
    value = {'quality': '4K' if height >= 2160 else f'{height}p', 'quality_icon': '📺',
        'resolution': f"{video.get('Width')}×{height}",
        'video_codec': str(video.get('Codec') or '').upper(),
        'audio_codec': str(audio.get('Codec') or '').upper(), 'hdr': ''}
    for key in (item.get('Id'), *ids):
        if key: QUALITY[str(key)] = value
    # Retain only recent notifications; this cache is not a library database.
    while len(QUALITY) > 128: QUALITY.pop(next(iter(QUALITY)))

def install_quality(module):
    install_images(module)
    original = module.get_media_quality_info
    if getattr(original, '_metadata_fallback', False): return
    def get_quality(item_id):
        return QUALITY.get(str(item_id)) or original(item_id)
    get_quality._metadata_fallback = True
    module.get_media_quality_info = get_quality


# Retry only reads against the already-configured Emby endpoint. Authentication,
# notification targets, queue timing, and original media remain unchanged.
_NOTIFICATION_READ_ATTEMPTS = 2
_NOTIFICATION_READ_TIMEOUT = (2.0, 4.0)
_NOTIFICATION_READ_BACKOFF = 0.5
_NOTIFICATION_RETRY_HTTP = {408, 425, 429, 500, 502, 503, 504}
_MAX_NOTIFICATION_IMAGE_BYTES = 8 * 1024 * 1024


def _notification_get(url, *, item_id, operation, retry_missing=False, **kwargs):
    """Bound attempts and report safe diagnostics, never URLs or credentials."""
    endpoint = urlsplit(url)
    kwargs['timeout'] = _NOTIFICATION_READ_TIMEOUT
    for attempt in range(1, _NOTIFICATION_READ_ATTEMPTS + 1):
        response = None
        try:
            response = requests.get(url, **kwargs)
            response.raise_for_status()
            return response
        except requests.RequestException as exc:
            failed_response = getattr(exc, 'response', None)
            status = getattr(failed_response, 'status_code', None)
            retryable = (
                isinstance(exc, (requests.ConnectionError, requests.Timeout))
                or status in _NOTIFICATION_RETRY_HTTP
                or (retry_missing and status == 404)
            )
            will_retry = retryable and attempt < _NOTIFICATION_READ_ATTEMPTS
            log.warning(
                '[EP-POSTER] read_failed operation=%s item=%s host=%s port=%s '
                'attempt=%d error=%s status=%s retry=%s',
                operation, item_id, endpoint.hostname, endpoint.port,
                attempt, type(exc).__name__, status, will_retry,
            )
            if response is not None:
                response.close()
            if not will_retry:
                raise
            time.sleep(_NOTIFICATION_READ_BACKOFF)
    raise RuntimeError('notification_read_attempts_exhausted')


def install_images(module):
    """Patch the existing notifier's read-only image getter, once per process."""
    notifier_class = getattr(module, 'NotificationBot', None)
    original = getattr(notifier_class, '_download_emby_image', None)
    if original is None or getattr(original, '__ep_poster_retry__', False):
        return

    def download_emby_image(self, item_id, img_type='Primary', image_tag=None):
        del self
        cfg = module.cfg
        host = str(cfg.get('emby_host') or '').rstrip('/')
        if not host or not item_id or not cfg.get('emby_api_key'):
            log.warning('[EP-POSTER] unavailable item=%s kind=%s reason=missing_configuration', item_id, img_type)
            return None
        response = None
        try:
            params = {'maxHeight': 720, 'maxWidth': 1280, 'quality': 90} if img_type == 'Backdrop' else {'maxHeight': 800, 'maxWidth': 600, 'quality': 90}
            if image_tag:
                params['tag'] = image_tag
            response = _notification_get(
                host + '/emby/Items/' + quote(str(item_id), safe='')
                + '/Images/' + quote(str(img_type), safe=''),
                item_id=str(item_id), operation='image:' + str(img_type),
                retry_missing=True, params=params,
                headers=module.get_emby_auth_headers(),
            )
            content = response.content
            if not content or len(content) > _MAX_NOTIFICATION_IMAGE_BYTES:
                raise ValueError('invalid_image_size')
            image = io.BytesIO(content)
            with Image.open(image) as decoded:
                decoded.verify()
            image.seek(0)
            log.info('[EP-POSTER] image_ready item=%s kind=%s bytes=%d', item_id, img_type, len(content))
            return image
        except Exception as exc:
            # Preserve the vendor's notification fallback, rather than blocking
            # a whole batch forever when Emby is unavailable or has no image.
            log.warning('[EP-POSTER] image_unavailable item=%s kind=%s error=%s', item_id, img_type, type(exc).__name__)
            return None
        finally:
            if response is not None:
                response.close()

    download_emby_image.__ep_poster_retry__ = True
    download_emby_image.__ep_poster_retry_original__ = original
    notifier_class._download_emby_image = download_emby_image
    log.info('[EP-POSTER] image_retry_patch_installed attempts=%d', _NOTIFICATION_READ_ATTEMPTS)
