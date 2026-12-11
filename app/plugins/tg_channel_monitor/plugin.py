"""MediaHub plugin: public Telegram channel gap monitor."""
from __future__ import annotations

import threading
import time
from pathlib import Path

from fastapi import Depends, HTTPException, Request

from app.core.deps import CurrentUser, require_admin
from app.plugins.base import PluginBase

from .monitor import Monitor
from .rules import resolve_dry_run
from .store import MonitorStore

DATA = Path('/workspace/data/plugin-data/tg_channel_monitor')
DEFAULT_CHANNELS = 'https://t.me/Lsp115\nhttps://t.me/QukanMovie'


def _as_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _truthy(value) -> bool:
    return value is True or str(value or '').strip().lower() in ('1', 'true', 'on', 'yes')


def require_plugin_admin(request: Request) -> CurrentUser:
    """Admin-only gate: 401 when anonymous, 403 for any authenticated non-admin."""
    session = getattr(request, 'session', None) or {}
    user = session.get('user') if hasattr(session, 'get') else None
    if isinstance(user, dict) and user.get('id'):
        if str(user.get('role') or '') == 'admin':
            return require_admin(request)
        raise HTTPException(403, '需要管理员权限')
    req_user = session.get('req_user') if hasattr(session, 'get') else None
    if req_user:
        raise HTTPException(403, '需要管理员权限')
    raise HTTPException(401, '未登录', headers={'WWW-Authenticate': ''})


class TgChannelMonitorPlugin(PluginBase):
    id = 'tg_channel_monitor'
    name = 'TG 频道监控补缺'
    description = '监控公开 Telegram 频道，命中缺失管理、未完成求片或库内无资源时自动补齐'
    icon = 'fa-tower-broadcast'
    icon_color = 'from-teal-500 to-sky-600'
    version = '1.0.0'
    author = 'MediaHub'
    panel_enabled = True
    panel_button_text = '监控面板'
    panel_button_icon = 'fa-satellite-dish'
    panel_button_color = 'text-teal-500'
    panel_has_style = False
    panel_hide_config = False

    def __init__(self):
        super().__init__()
        DATA.mkdir(parents=True, exist_ok=True)
        self.store = MonitorStore(str(DATA / 'state.db'))
        self.monitor = Monitor(self.store, settings_getter=self.settings, logger=self.log)
        self._thread: threading.Thread | None = None
        self._next_scan = 0.0
        self._scan_thread: threading.Thread | None = None
        self._routes()

    # -- configuration -------------------------------------------------
    def get_config_schema(self):
        return [
            {'key': 'channels', 'label': '公开频道', 'type': 'textarea',
             'default': DEFAULT_CHANNELS,
             'hint': '每行一个公开频道，例如 https://t.me/Lsp115 或 @Lsp115；不支持私密频道/邀请链接'},
            {'key': 'interval_minutes', 'label': '轮询间隔（分钟）', 'type': 'number', 'default': '10',
             'hint': '5–120 分钟；失败频道自动退避'},
            {'key': 'proxy', 'label': '抓取代理', 'type': 'text', 'default': 'http://127.0.0.1:7890',
             'hint': '访问 t.me / TMDB 使用的 HTTP 代理，留空直连'},
            {'key': 'enable_115', 'label': '启用 115 来源', 'type': 'toggle', 'default': True},
            {'key': 'enable_quark', 'label': '启用夸克来源（quark115 兜底）', 'type': 'toggle', 'default': True},
            {'key': 'prefer_115', 'label': '同资源优先 115 直转', 'type': 'toggle', 'default': True},
            {'key': 'auto_new_enabled', 'label': '库内无资源自动入库（含 S01 防残缺）', 'type': 'toggle', 'default': True,
             'hint': '电影无库直入；剧集仅在分享含 S01 时直入，S02+ 且库内无 S01 一律跳过并记录原因'},
            {'key': 'enable_wash', 'label': '电影双版本/洗版与剧集整季洗版', 'type': 'toggle', 'default': True,
             'hint': '电影同目录最多 1080p + 4K 双版本；REMUX 最高，非 REMUX 不能反洗；剧集仅完整整季且严格更高画质才洗，低画质旧文件移入 115 /冗余数据/tg_wash_backup/'},
            {'key': 'auto_ingest', 'label': '总开关：自动执行转存入库', 'type': 'toggle', 'default': False,
             'hint': '关闭时“立即巡检”只做 dry-run，不产生真实转存；确认后再开启'},
            {'key': 'initial_limit', 'label': '单次读取消息数', 'type': 'number', 'default': '20',
             'hint': '1–50；首次巡检只建立游标，不回灌历史消息'},
        ]

    def settings(self) -> dict:
        raw = self._get_config() or {}
        from overlay.telegram_forward_source import normalize_channels
        text = str(raw.get('channels') or DEFAULT_CHANNELS)
        try:
            names = normalize_channels(text)
        except ValueError:
            names = normalize_channels(DEFAULT_CHANNELS)
        interval = max(5, min(120, _as_int(raw.get('interval_minutes'), 10) or 10))
        proxy = str(raw.get('proxy') if raw.get('proxy') is not None else 'http://127.0.0.1:7890').strip()
        if not proxy:
            try:
                from app.core.config import cfg
                proxy = str(cfg.get('proxy_url') or '').strip()
            except Exception:
                proxy = ''
        try:
            from app.core.config import cfg
            tmdb_key = str(cfg.get('tmdb_api_key') or '')
        except Exception:
            tmdb_key = ''
        return {
            'channels': [f'https://t.me/{name}' for name in names],
            'interval_seconds': interval * 60,
            'interval_minutes': interval,
            'proxy': proxy,
            'enable_115': _truthy(raw.get('enable_115', True)),
            'enable_quark': _truthy(raw.get('enable_quark', True)),
            'prefer_115': _truthy(raw.get('prefer_115', True)),
            'auto_new': _truthy(raw.get('auto_new_enabled', True)),
            'enable_wash': _truthy(raw.get('enable_wash', True)),
            'auto_ingest': _truthy(raw.get('auto_ingest', False)),
            'initial_limit': max(1, min(50, _as_int(raw.get('initial_limit'), 20) or 20)),
            'tmdb_key': tmdb_key,
        }

    def _encrypt_config_fields(self, raw: dict) -> dict:
        if not isinstance(raw, dict):
            raise HTTPException(422, '配置格式无效')
        from overlay.telegram_forward_source import normalize_channels
        clean = dict(raw)
        try:
            names = normalize_channels(raw.get('channels') or DEFAULT_CHANNELS)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        if not names:
            raise HTTPException(422, '至少配置一个公开频道')
        clean['channels'] = '\n'.join(f'https://t.me/{name}' for name in names)
        clean['interval_minutes'] = str(max(5, min(120, _as_int(raw.get('interval_minutes'), 10) or 10)))
        clean['initial_limit'] = str(max(1, min(50, _as_int(raw.get('initial_limit'), 20) or 20)))
        clean['proxy'] = str(raw.get('proxy') or '').strip()
        for key, default in (('enable_115', True), ('enable_quark', True), ('prefer_115', True),
                             ('auto_new_enabled', True), ('enable_wash', True), ('auto_ingest', False)):
            clean[key] = _truthy(raw.get(key, default))
        return clean

    # -- lifecycle -----------------------------------------------------
    def on_enable(self):
        if self._thread and self._thread.is_alive():
            return
        self.monitor.stop.clear()
        self._thread = threading.Thread(target=self._loop, name='tg-channel-monitor', daemon=True)
        self._thread.start()

    def on_disable(self):
        self.monitor.stop.set()

    def _loop(self):
        while not self.monitor.stop.wait(3):
            if not self.enabled:
                continue
            try:
                cfg = self.settings()
                if time.time() >= self._next_scan:
                    self._next_scan = time.time() + cfg['interval_seconds']
                    self._start_scan(dry_run=not cfg['auto_ingest'], limit=cfg['initial_limit'])
                self.monitor.sync_jobs()
                self.monitor.process_movie_jobs(cfg)
                self.store.prune()
            except Exception as exc:
                self.monitor.log('后台巡检异常：' + type(exc).__name__, 'warning', key='loop-error')

    def _start_scan(self, *, dry_run: bool, limit: int):
        if self._scan_thread and self._scan_thread.is_alive():
            return
        def run():
            try:
                result = self.monitor.scan_once(dry_run=dry_run, limit=limit)
                mode = 'dry-run' if dry_run else '自动'
                self.log(f"巡检完成（{mode}）：" + '，'.join(
                    f"{row['channel']} {row.get('matched', 0)} 命中" for row in result['channels']), notify=False)
            except Exception as exc:
                self.monitor.log('巡检失败：' + type(exc).__name__, 'warning', key='scan-error')
        self._scan_thread = threading.Thread(target=run, name='tg-channel-scan', daemon=True)
        self._scan_thread.start()

    # -- routes --------------------------------------------------------
    def _routes(self):
        @self.router.get('/status')
        def status(request: Request, user: CurrentUser = Depends(require_plugin_admin)):
            cfg = self.settings()
            data = self.monitor.status()
            data['settings'] = {
                'channels': cfg['channels'], 'interval_minutes': cfg['interval_minutes'],
                'proxy': cfg['proxy'], 'enable_115': cfg['enable_115'],
                'enable_quark': cfg['enable_quark'], 'auto_new': cfg['auto_new'],
                'enable_wash': cfg['enable_wash'], 'auto_ingest': cfg['auto_ingest'],
                'prefer_115': cfg['prefer_115'],
            }
            data['last_scan'] = self.store.get_meta('last_scan', None)
            data['worker_alive'] = bool(self._thread and self._thread.is_alive())
            return data

        @self.router.get('/channels')
        def channels(request: Request, user: CurrentUser = Depends(require_plugin_admin)):
            return {'items': self.store.channels()}

        @self.router.get('/records')
        def records(request: Request, status: str = '', limit: int = 100,
                    user: CurrentUser = Depends(require_plugin_admin)):
            return {'items': self.store.records(status, limit)}

        @self.router.post('/scan')
        async def scan(request: Request, user: CurrentUser = Depends(require_plugin_admin)):
            body = await request.json() if await request.body() else {}
            cfg = self.settings()
            dry_run = resolve_dry_run(cfg['auto_ingest'], body.get('dry_run'))
            limit = max(1, min(50, _as_int(body.get('limit'), cfg['initial_limit']) or cfg['initial_limit']))
            self._start_scan(dry_run=dry_run, limit=limit)
            return {'ok': True, 'dry_run': dry_run, 'limit': limit,
                    'message': '已开始巡检' if dry_run else '已开始自动巡检'}

        @self.router.post('/records/{record_id}/retry')
        def retry(record_id: int, request: Request, user: CurrentUser = Depends(require_plugin_admin)):
            cfg = self.settings()
            if not cfg['auto_ingest']:
                raise HTTPException(409, '自动入库总开关未开启，无法重试真实转存')
            try:
                return self.monitor.retry(record_id, cfg)
            except Exception as exc:
                raise HTTPException(409, str(exc)[:300]) from None

        @self.router.get('/logs')
        def logs(request: Request, limit: int = 50, user: CurrentUser = Depends(require_plugin_admin)):
            return {'items': self.get_logs(max(1, min(200, int(limit or 50))))}

        @self.router.get('/dry-run')
        def dry_run(request: Request, user: CurrentUser = Depends(require_plugin_admin)):
            return self.store.get_meta('last_scan', {'channels': [], 'dry_run': True})
