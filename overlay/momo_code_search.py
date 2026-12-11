"""EmbyPulse × MOMO「编号专属搜索」桥接补丁。

链路：
    浏览器 GET /api/requests/code-search?code=SSIS-001
      → MOMO 本地磁力索引                     （无需 JavDB 登录，优先路径）
      → 本地未命中时才查 JavDB               （补充新增番号）
      → 归一化 → **按调用者的解锁状态决定是否吐出磁力链** → 返回

为什么不用绕 Telegram：站点直连 MOMO 内部检索接口，
「直接发番号」触发的就是上面这几个接口，站点直连等价且更稳。

## 付费墙（搜索免费，解锁磁力链扣积分）

- 搜索**免费**：封面 / 番号 / 评分 / 演员 / 标签 / 磁力**条数**照常返回。
- 磁力链**默认遮蔽**：未解锁时 `data.magnets = []`，只给 `data.magnet_count`。
  ⚠️ 遮蔽在**服务端**做，前端拿不到链接 —— 不是 CSS 藏起来。
- 解锁：`POST /api/requests/code-search/unlock`，按 `point_config.req_cost`（默认 10）扣分，
  写 `point_logs` 流水，并在 `code_search_unlocks` 落一条记录。
- **同一用户同一番号只扣一次**（`UNIQUE(user_id, code)`），重复解锁返回 `already:true` 且不扣分。

## 一键入库（动作由 MOMO 执行，站点只做代理）

`POST /api/requests/code-search/push` → 站点调 MOMO 的
`POST /api/downloader/push-magnet-to-clouddrive`，由 MOMO 把磁力推给 **CloudDrive2 → 115**。
站点**自己不碰 115、不写 MOMO 的任务表**，只转发 + 记录。

MOMO 侧契约（实测）：
    必填只有 magnet_url；title / magnet_id / custom_path / skip_notify 可选。
    成功 → {"success":true,"data":{"save_path":"/115open/115/momo订阅",...}}
    重复 → {"success":true,"data":{"already_exists":true}}   ← 天然幂等
    失败 → **HTTP 200 但 success:false**（例：`code: 10004, 错误的链接`）← 必须校验 success！

⚠️ 两条防白嫖：
  1. 必须**已解锁**才能推送。
  2. 服务端校验 `magnet_url` 的 info hash **必须出现在该番号的真实磁力列表里** ——
     否则任何登录用户都能拿站点当「任意资源 → 我的 115」的免费离线代理。

## 配置

`/workspace/config/config.json`：
    momo_base_url  默认 http://127.0.0.1:8010
    momo_username  MOMO 账号
    momo_password  MOMO 口令

`emby_pulse.db` → `point_config`（键值表，可后台改，无需重启）：
    req_cost                    解锁单价，默认 10（**沿用站点求片心愿的键**）
    enable_points               积分总开关，=0 时解锁免费
    code_search_unlock_enabled  本功能开关，=0 时解锁免费（但不出付费墙）
    code_search_vip_free        默认 1：users_meta.req_free=1 的用户免扣（与求片心愿语义一致）
    code_search_push_daily      一键入库每日上限，**默认 50**（0 = 不限）。
                                解锁是「10 分永久」，而一个番号动辄 30+ 条磁力 ——
                                没有上限的话 10 分就能往 115 里灌几十个任务。

一键入库**不额外扣分**：解锁时已经付过费了。想改成推送也收费，再往这里加键 + 扣分/退款逻辑，
别在没测过退款路径的情况下上线。

## 入库质量（番号级徽标）

搜索结果里多一个 `data.library`：`{in_library, resolution, resolution_assumed, cnsub,
size_gb, files, file}`，前端在番号行渲染成 `4K / 中字 / 8.67 GB` 这类徽标。

数据源是 **cloud-media-sync 的 `cms-online.db`**，**不是** MOMO 的 PostgreSQL ——
2026-09-12 把 MOMO 的库全扫了一遍，确认 PG 里**没有分辨率数据**
（`emby_items.resolution` 159/159 全 NULL，详见 `_build_cms_index()` 上方的实测清单）。
而 `cms-online.db` 的 115 路径/文件名直接编码了画质与字幕，`size` 100% 填充。

⚠️ 前置条件：`/cms-config/cms-online.db` 必须对 `embyuser`(uid 999) 可读。
应用跑在 uid 999，而该文件原本在 999 视角下是 750 → 读不了。**必须 `chmod 644`**
（`update.sh` / `deploy.sh` 里有这一步和自检）。

安装：install_momo_code_search(app)，由 overlay/entry.py 末尾调用。
"""
from __future__ import annotations

import asyncio
import logging
import os
import re
import sqlite3
import threading
import time
from typing import Any

import httpx
from fastapi import Depends, Request
from fastapi.responses import RedirectResponse, Response
from pydantic import BaseModel, Field

from app.core.deps import CurrentUser, get_current_user, require_login

logger = logging.getLogger("uvicorn")

# 番号形态：字母/数字混合段 + 分隔符 + 数字段（兼容 SSIS-001 / abc_123 / AB-12345）。
#
# ⚠️ v8（2026-09-12）：原来写的是 `^[A-Za-z]{2,10}[-_]\d{2,6}$`，要求番号**必须以字母开头**，
#    结果把 24 个「已经入库 Emby、能直接播」的番号挡在门外 —— 用户搜出来是
#    「不是合法的编号格式」，自然也就永远看不到「已入库」标记：
#      200GANA-3270  259LUXU-1892  300MIUM-1279  393OTIM-068  420HHL-047
#      544IDJS-103   556PTPJ-007   566QPT-002    571ECSN-001  589AGCN-013
#      FC2-1192061   FC2-1560542   FC2-1766790   FC2-1817510  …
#    实测：Emby 小姐姐库 163 个番号里 24 个（14.7%）被旧闸门挡住；放宽后 0 个被挡。
#    放宽不会放进垃圾 —— 数字段下限仍是 2 位，`AB-1` 这类依然拒掉。
CODE_RE = re.compile(r"^[A-Za-z0-9]{2,10}[-_]\d{2,7}$")

CACHE_TTL = 1800.0      # 秒。实测冷拉一部影片要 ~17s（上游 JavDB 首次抓取），
                        # 缓存久一点能显著降低用户等待，影片元数据本身也很少变
CACHE_MAX = 500
TOKEN_TTL = 3600.0      # 保守值；MOMO 实际给 30 天，401 时会自动重登

_LOCK = threading.Lock()
_STATE: dict[str, Any] = {"cache": {}, "logged_in": False}
_CLIENT: httpx.Client | None = None

DB_PATH = os.environ.get("EP_SYSTEM_DB") or "/workspace/data/emby_pulse.db"


# ---------------------------------------------------------------- MOMO 基础设施

def _cfg(key: str, default: str = "") -> str:
    """读配置。优先 MOMO_* 环境变量，其次 vendor 的 cfg（config.json），最后默认值。"""
    env_key = key.upper()
    if os.environ.get(env_key):
        return os.environ[env_key]
    try:
        from app.core.config import cfg  # vendor 配置对象
        value = cfg.get(key)
        if value:
            return str(value)
    except Exception:
        pass
    return default


def _base() -> str:
    return _cfg("momo_base_url", "http://127.0.0.1:8010").rstrip("/")


def _client() -> httpx.Client:
    """常驻 Client：cookie jar 会自动带上 session_token，无需手工管理。"""
    global _CLIENT
    if _CLIENT is None:
        # trust_env=False：容器内访问 127.0.0.1，绝不能被 HTTP_PROXY 劫持
        # timeout 45s：冷拉影片详情实测要 ~17s，留足余量
        _CLIENT = httpx.Client(timeout=45.0, trust_env=False, follow_redirects=True)
    return _CLIENT


def _login(force: bool = False) -> None:
    with _LOCK:
        if _STATE["logged_in"] and not force:
            return
        user = _cfg("momo_username")
        pwd = _cfg("momo_password")
        if not user or not pwd:
            raise RuntimeError("momo_username / momo_password 未配置")
        r = _client().post(f"{_base()}/api/auth/login",
                           json={"username": user, "password": pwd, "remember_me": True})
        if r.status_code != 200:
            raise RuntimeError(f"MOMO 登录失败 HTTP {r.status_code}: {r.text[:120]}")
        if not r.json().get("success"):
            raise RuntimeError("MOMO 登录返回 success=false")
        _STATE["logged_in"] = True
        logger.info("[EP-CODE-SEARCH] momo login ok")


def _get(path: str, params: dict | None = None, attempts: int = 3) -> dict:
    """带自动重登 + success 重试的 GET。

    ⚠️ 实测坑：MOMO 的 /api/javdb/movies/<id> 在**首次冷拉**某部影片时，
    上游 JavDB 可能超时，此时它会返回 **HTTP 200 但 success=false**（缓存预热后即正常）。
    只判断 HTTP 状态码会静默拿到空详情 —— 所以必须校验 success 并重试。
    """
    _login()
    relogged = False
    last_err = ""
    for i in range(max(1, attempts)):
        try:
            r = _client().get(f"{_base()}{path}", params=params)
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
        else:
            if r.status_code == 401 and not relogged:
                relogged = True
                with _LOCK:
                    _STATE["logged_in"] = False
                _login(force=True)
                continue
            if r.status_code != 200:
                last_err = f"HTTP {r.status_code}: {r.text[:120]}"
            else:
                try:
                    payload = r.json()
                except Exception:
                    last_err = "响应非 JSON"
                else:
                    if payload.get("success"):
                        return payload
                    last_err = f"success=false: {str(payload.get('message'))[:100]}"
        if i < attempts - 1:
            time.sleep(0.5 * (i + 1))          # 0.5s / 1.0s 退避，等上游缓存预热
    raise RuntimeError(f"MOMO {path} 重试 {attempts} 次仍失败 —— {last_err}")


def _post(path: str, payload: dict, attempts: int = 2) -> dict:
    """带自动重登 + success 重试的 POST。

    ⚠️ 和 GET 同一个坑：MOMO 的推送接口失败时返回 **HTTP 200 但 success:false**
    （例：`CloudDrive错误: ... code: 10004, message: 错误的链接`）。
    只看 HTTP 状态码会把「推送失败」当成成功报给用户。

    重试是安全的：CD2 按 info hash 去重，重复推送返回 already_exists。
    """
    _login()
    relogged = False
    last_err = ""
    for i in range(max(1, attempts)):
        try:
            r = _client().post(f"{_base()}{path}", json=payload)
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
        else:
            if r.status_code == 401 and not relogged:
                relogged = True
                with _LOCK:
                    _STATE["logged_in"] = False
                _login(force=True)
                continue
            if r.status_code not in (200, 201):
                last_err = f"HTTP {r.status_code}: {r.text[:120]}"
            else:
                try:
                    body = r.json()
                except Exception:
                    last_err = "响应非 JSON"
                else:
                    if body.get("success"):
                        return body
                    # success:false 分两类：真失败 vs 幂等命中（后者 success 为 true，不会走到这）
                    last_err = f"success=false: {str(body.get('message'))[:160]}"
                    # 「错误的链接」这类是确定性失败，重试没意义
                    if "错误的链接" in last_err or "10004" in last_err:
                        break
        if i < attempts - 1:
            time.sleep(0.5 * (i + 1))
    raise RuntimeError(f"MOMO {path} 失败 —— {last_err}")


def _cache_get(key: str) -> Any | None:
    with _LOCK:
        hit = _STATE["cache"].get(key)
    if hit and hit[0] > time.time():
        return hit[1]
    return None


def _cache_put(key: str, value: Any) -> None:
    with _LOCK:
        cache = _STATE["cache"]
        cache[key] = (time.time() + CACHE_TTL, value)
        if len(cache) > CACHE_MAX:
            for k in sorted(cache, key=lambda k: cache[k][0])[: len(cache) - CACHE_MAX]:
                cache.pop(k, None)


# ---------------------------------------------------------------- 积分 / 解锁

_UNLOCK_SCHEMA = """
CREATE TABLE IF NOT EXISTS code_search_unlocks (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id     TEXT    NOT NULL,
  username    TEXT    NOT NULL DEFAULT '',
  code        TEXT    NOT NULL,
  movie_id    TEXT    NOT NULL DEFAULT '',
  title       TEXT    NOT NULL DEFAULT '',
  points_cost INTEGER NOT NULL DEFAULT 0,
  created_at  TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_code_unlock_user_code
  ON code_search_unlocks(user_id, code);
CREATE INDEX IF NOT EXISTS idx_code_unlock_user
  ON code_search_unlocks(user_id, created_at DESC);
"""

# 一键入库台账：只记「谁把哪个磁力推给了 MOMO」，不碰 MOMO 的任务表。
# UNIQUE(user_id, magnet_hash) → 同一用户重复点同一磁力不会再打一次 MOMO。
_PUSH_SCHEMA = """
CREATE TABLE IF NOT EXISTS code_search_pushes (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id     TEXT    NOT NULL,
  username    TEXT    NOT NULL DEFAULT '',
  code        TEXT    NOT NULL,
  magnet_hash TEXT    NOT NULL,
  title       TEXT    NOT NULL DEFAULT '',
  save_path   TEXT    NOT NULL DEFAULT '',
  status      TEXT    NOT NULL DEFAULT 'pushed',
  message     TEXT    NOT NULL DEFAULT '',
  created_at  TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_code_push_user_hash
  ON code_search_pushes(user_id, magnet_hash);
CREATE INDEX IF NOT EXISTS idx_code_push_user
  ON code_search_pushes(user_id, created_at DESC);
"""

_SCHEMA_READY = False


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA busy_timeout=30000")
    except Exception:
        pass
    return conn


def ensure_unlock_schema() -> None:
    """幂等建表。install 时调一次，之后由 _ensure_schema_once() 兜底。"""
    global _SCHEMA_READY
    conn = _db()
    try:
        conn.executescript(_UNLOCK_SCHEMA)
        conn.executescript(_PUSH_SCHEMA)
        _SCHEMA_READY = True
    finally:
        conn.close()


def _ensure_schema_once() -> None:
    if _SCHEMA_READY:
        return
    try:
        ensure_unlock_schema()
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] ensure_unlock_schema failed: {exc}")


def _cfg_int(key: str, default: int) -> int:
    """读 point_config 键值表（后台可改，无需重启）。"""
    try:
        conn = _db()
        try:
            row = conn.execute("SELECT value FROM point_config WHERE key=?", (key,)).fetchone()
        finally:
            conn.close()
        if row and str(row[0]).strip() not in ("", "None"):
            return int(float(str(row[0]).strip()))
    except Exception:
        pass
    return default


def _unlock_enabled() -> bool:
    return _cfg_int("code_search_unlock_enabled", 1) == 1


def _base_price() -> int:
    """单价。沿用站点求片心愿的 req_cost；积分总开关或本功能关掉时免费。"""
    if not _unlock_enabled():
        return 0
    if _cfg_int("enable_points", 1) != 1:
        return 0
    return max(0, _cfg_int("req_cost", 10))


def _push_daily_limit() -> int:
    """每人每天最多推几条。0 = 不限。

    为什么需要它：解锁是「一次 10 分、永久有效」，而一个番号动辄 30+ 条磁力 ——
    没有上限的话，10 分就能往管理员的 115 里灌几十个任务。默认 50 足够正常使用，
    又挡住了「拿站点当批量离线工具」的用法。
    """
    if not _unlock_enabled():
        return 0
    return max(0, _cfg_int("code_search_push_daily", 50))


def _today_push_count(conn: sqlite3.Connection, uid: str) -> int:
    """今天的成功推送条数。

    ⚠️ created_at 由 SQLite CURRENT_TIMESTAMP 写入，是 **UTC**；
    必须先用 datetime(created_at,'localtime') 转本地再和「本地今天零点」比，
    否则东八区凌晨到早上 8 点这段时间会算成 0（实测踩过这个坑）。
    """
    try:
        row = conn.execute(
            "SELECT COUNT(*) FROM code_search_pushes"
            " WHERE user_id=? AND status IN ('pushed','exists')"
            "   AND datetime(created_at,'localtime') >= datetime('now','localtime','start of day')",
            (uid,)).fetchone()
    except sqlite3.OperationalError:
        return 0
    return int(row[0]) if row else 0


def _norm_code(code: str) -> str:
    """番号归一化：去空格、转大写、下划线统一成连字符。

    这样 `abp_001` / `abp-001` / `ABP-001` 视为同一个番号，
    用户换着写法搜也不会被重复扣分。
    """
    return (code or "").strip().upper().replace("_", "-")


def _is_vip(conn: sqlite3.Connection, uid: str) -> bool:
    if _cfg_int("code_search_vip_free", 1) != 1:
        return False
    try:
        row = conn.execute("SELECT req_free FROM users_meta WHERE user_id=?", (uid,)).fetchone()
        return bool(row and int(row[0] or 0) == 1)
    except Exception:
        return False


def _price_for(uid: str | None) -> int:
    """该用户实际要付多少分（VIP 可能为 0）。"""
    base = _base_price()
    if not base or not uid:
        return base
    try:
        conn = _db()
        try:
            return 0 if _is_vip(conn, uid) else base
        finally:
            conn.close()
    except Exception:
        return base


def _balance(conn: sqlite3.Connection, uid: str) -> int:
    row = conn.execute("SELECT points FROM users_meta WHERE user_id=?", (uid,)).fetchone()
    return int(row[0]) if row else 0


def _is_unlocked(conn: sqlite3.Connection, uid: str, code: str) -> bool:
    try:
        row = conn.execute(
            "SELECT 1 FROM code_search_unlocks WHERE user_id=? AND code=?", (uid, code)).fetchone()
    except sqlite3.OperationalError:
        return False            # 表还没建好
    return row is not None


def _quote(uid: str, code: str) -> dict[str, Any]:
    """给前端用的报价：解没解锁、要多少分、够不够。"""
    _ensure_schema_once()
    cost = _price_for(uid)
    conn = _db()
    try:
        unlocked = _is_unlocked(conn, uid, code)
        balance = _balance(conn, uid)
    finally:
        conn.close()
    return {
        "code": code,
        "unlocked": unlocked,
        "cost": cost,
        "balance": balance,
        "can_afford": cost == 0 or balance >= cost,
        "short": max(0, cost - balance),
        "enabled": _unlock_enabled(),
        "free": cost == 0,
    }


def _do_unlock(uid: str, uname: str, code: str, movie_id: str, title: str) -> dict[str, Any]:
    """扣分 + 落流水 + 记解锁，**全部在一个 BEGIN IMMEDIATE 事务里**。

    没有异步推送，所以没有「扣了分却没成功」的中间态 —— 也就不需要退款逻辑。
    """
    _ensure_schema_once()
    cost = _price_for(uid)

    conn = _db()
    try:
        conn.execute("BEGIN IMMEDIATE")     # 立刻拿写锁，防并发双扣
        try:
            # 1) 幂等：同一用户同一番号只扣一次
            hit = conn.execute(
                "SELECT points_cost FROM code_search_unlocks WHERE user_id=? AND code=?",
                (uid, code)).fetchone()
            if hit is not None:
                conn.rollback()
                return {"status": "success", "data": {
                    "code": code, "already": True, "cost": 0,
                    "points_cost": int(hit[0] or 0), "balance": _balance(conn, uid)}}

            # 2) 扣分：把余额校验写进 WHERE，一条语句保证不会扣成负数
            if cost:
                cur = conn.execute(
                    "UPDATE users_meta SET points = points - ? WHERE user_id=? AND points >= ?",
                    (cost, uid, cost))
                if cur.rowcount == 0:
                    conn.rollback()
                    bal = _balance(conn, uid)
                    return {"status": "error", "code": "INSUFFICIENT_POINTS",
                            "message": f"积分不足，需要 {cost}，当前 {bal}",
                            "data": {"balance": bal, "cost": cost, "short": cost - bal}}
                balance = _balance(conn, uid)
                conn.execute(
                    "INSERT INTO point_logs(user_id, username, action, amount, balance)"
                    " VALUES(?,?,?,?,?)",
                    (uid, uname, f"解锁磁力: {code}", -cost, balance))
            else:
                balance = _balance(conn, uid)

            # 3) 记解锁
            conn.execute(
                "INSERT INTO code_search_unlocks"
                "(user_id, username, code, movie_id, title, points_cost) VALUES(?,?,?,?,?,?)",
                (uid, uname, code, movie_id[:64], title[:200], cost))
            conn.commit()
        except Exception:
            conn.rollback()
            raise
    finally:
        conn.close()

    logger.info(f"[EP-CODE-SEARCH] unlock {code} user={uname} cost={cost} balance={balance}")
    return {"status": "success", "data": {
        "code": code, "already": False, "cost": cost,
        "points_cost": cost, "balance": balance}}


# ---------------------------------------------------------------- 一键入库（代理 MOMO）

def _find_magnet(full: dict, magnet_url: str, magnet_hash: str) -> dict | None:
    """在**该番号的真实磁力列表**里找这条磁力。

    这一步是防白嫖的关键。不做校验的话，任何登录用户都能把任意 magnet 丢给站点，
    由站点转发给 MOMO 推到他自己的 115 —— 等于白送一个「任意资源离线」代理。
    """
    magnets = ((full.get("data") or {}).get("magnets")) or []
    want = (magnet_hash or _hash_of(magnet_url) or "").lower()
    if want:
        for m in magnets:
            if str(m.get("hash") or "").lower() == want:
                return m
    if magnet_url:
        for m in magnets:
            if m.get("magnet") == magnet_url:
                return m
    return None


def _push_to_momo(magnet_url: str, title: str, magnet_id: int | None) -> dict:
    """把磁力交给 MOMO，由它推给 CloudDrive2 → 115。站点不碰 115。

    ⚠️ 语义提醒：`success:true` 只代表 **CloudDrive2 接受了推送**，不代表 115 已下完。
    前端文案必须写「已推送」，不能写「已入库完成」。
    """
    payload: dict[str, Any] = {"magnet_url": magnet_url, "skip_notify": True}
    if title:
        payload["title"] = title[:200]
    if magnet_id:
        payload["magnet_id"] = magnet_id
    body = _post("/api/downloader/push-magnet-to-clouddrive", payload)
    data = body.get("data") or {}
    return {
        "save_path": str(data.get("save_path") or ""),
        "already_exists": bool(data.get("already_exists")),
        "message": str(body.get("message") or ""),
    }


def _record_push(uid: str, uname: str, code: str, mhash: str, title: str,
                 save_path: str, status: str, message: str) -> None:
    """写台账。UNIQUE(user_id, magnet_hash) → 同一用户重复点同一磁力只留一条。"""
    try:
        conn = _db()
        try:
            conn.execute(
                "INSERT INTO code_search_pushes"
                "(user_id, username, code, magnet_hash, title, save_path, status, message)"
                " VALUES(?,?,?,?,?,?,?,?)"
                " ON CONFLICT(user_id, magnet_hash) DO UPDATE SET"
                "   status=excluded.status, save_path=excluded.save_path,"
                "   message=excluded.message, created_at=CURRENT_TIMESTAMP",
                (uid, uname, code, mhash, (title or "")[:200], save_path, status, message[:300]))
        finally:
            conn.close()
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] record_push failed: {exc}")


def _do_push(uid: str, uname: str, code: str, magnet: dict, title: str) -> dict[str, Any]:
    """一键入库主流程。不扣分（解锁时已付费），只有每日条数上限。"""
    _ensure_schema_once()
    mhash = str(magnet.get("hash") or "").lower()
    if not mhash:
        return {"status": "error", "code": "BAD_MAGNET", "message": "这条磁力没有 info hash"}

    # 1) 站点侧幂等：同一个用户推过同一个 hash，直接回放上次结果
    conn = _db()
    try:
        row = conn.execute(
            "SELECT status, save_path, message FROM code_search_pushes"
            " WHERE user_id=? AND magnet_hash=?", (uid, mhash)).fetchone()
        if row is not None and row["status"] in ("pushed", "exists"):
            return {"status": "success", "data": {
                "code": code, "hash": mhash, "already": True, "cached": True,
                "save_path": row["save_path"],
                "already_exists": row["status"] == "exists",
                "message": row["message"] or "之前已经推送过了"}}

        # 2) 每日上限
        limit = _push_daily_limit()
        used = _today_push_count(conn, uid)
    finally:
        conn.close()

    if limit and used >= limit:
        return {"status": "error", "code": "PUSH_QUOTA_EXCEEDED",
                "message": f"今天的一键入库次数已用完（{used}/{limit}），明天再来",
                "data": {"used": used, "limit": limit}}

    # 3) 交给 MOMO
    try:
        res = _push_to_momo(magnet["magnet"], title or magnet.get("name") or code,
                            magnet.get("magnet_id"))
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] push failed code={code} hash={mhash}: {exc}")
        _record_push(uid, uname, code, mhash, title, "", "failed", str(exc))
        return {"status": "error", "code": "PUSH_FAILED",
                "message": f"入库失败：{exc}",
                "data": {"used": used, "limit": limit}}

    status = "exists" if res["already_exists"] else "pushed"
    _record_push(uid, uname, code, mhash, title, res["save_path"], status, res["message"])
    logger.info(f"[EP-CODE-SEARCH] push {code} hash={mhash} user={uname} "
                f"status={status} save_path={res['save_path']}")
    return {"status": "success", "data": {
        "code": code, "hash": mhash, "already": False, "cached": False,
        "save_path": res["save_path"], "already_exists": res["already_exists"],
        "message": res["message"], "used": used + 1, "limit": limit}}


# ---------------------------------------------------------------- 搜索

def _pick_movie(movies: list[dict], code: str) -> dict | None:
    """优先取 number 完全一致的，否则取第一条。"""
    if not movies:
        return None
    target = code.lower()
    return next((m for m in movies if str(m.get("number") or "").lower() == target), movies[0])


_BTIH_RE = re.compile(r"btih:([0-9a-fA-F]{40}|[2-7A-Za-z]{32})")


def _hash_of(uri: str) -> str:
    """从完整 magnet URI 里抽出 info hash（前端用它做稳定 key，也便于排查重复）。"""
    m = _BTIH_RE.search(uri or "")
    return m.group(1).lower() if m else ""


def _normalize(movie: dict, detail: dict, fallback_magnets: list[dict]) -> dict:
    """把 MOMO 的两三种磁力结构统一成前端好渲染的形状。"""
    magnets: list[dict] = []

    # 结构 A：详情接口 movie.magnets -> {name, hash, size(MB int), cnsub, hd, files_count, created_at}
    # magnet URI 故意**不带 dn 参数** —— 与 MOMO 官方前端一致（它推给 CD2 的就是裸 btih），
    # 少一个可能含中文的查询参数，115 侧解析更稳。名字走独立的 name 字段。
    for m in (detail.get("magnets") or []):
        h = m.get("hash")
        if not h:
            continue
        size_mb = m.get("size") or 0
        magnets.append({
            "name": m.get("name") or "",
            "size_text": f"{size_mb / 1024:.2f} GB" if size_mb else "",
            "file_count": m.get("files_count"),
            "date": m.get("created_at"),
            "cnsub": bool(m.get("cnsub")),
            "hd": bool(m.get("hd")),
            "source": "javdb",
            "hash": h,
            "magnet": f"magnet:?xt=urn:btih:{h}",
            "magnet_id": None,          # 详情接口的磁力没有数字 id
            "thread_url": None,
        })

    # 结构 B：磁力接口 magnets[].magnets -> 完整 magnet URI 字符串数组
    # 这里的 it["id"] 是**数字**，正是 MOMO 推送接口的 magnet_id 来源
    for it in fallback_magnets:
        uris = [u for u in (it.get("magnets") or []) if isinstance(u, str) and u.startswith("magnet:")]
        mid = it.get("id")
        for uri in uris:
            magnets.append({
                "name": it.get("title") or "",
                "size_text": it.get("size") or "",
                "file_count": None,
                "date": (it.get("published_at") or it.get("created_at") or "")[:10],
                "cnsub": None,
                "hd": None,
                "source": it.get("forum_name") or it.get("source_site") or "",
                "hash": _hash_of(uri),
                "magnet": uri,
                "magnet_id": mid if isinstance(mid, int) else None,
                "thread_url": it.get("url"),
                "cover_url": it.get("cover_url"),
            })

    return {
        "code": detail.get("number") or movie.get("number"),
        "movie": {
            "id": detail.get("id") or movie.get("id"),
            "number": detail.get("number") or movie.get("number"),
            "title": detail.get("title") or movie.get("title"),
            "cover_url": detail.get("cover_url") or movie.get("cover_url"),
            "thumb_url": detail.get("thumb_url") or movie.get("thumb_url"),
            "score": detail.get("score"),
            "reviews_count": detail.get("reviews_count"),
            "release_date": detail.get("release_date") or movie.get("release_date"),
            "duration": detail.get("duration") or movie.get("duration"),
            "maker_name": detail.get("maker_name"),
            "series_name": detail.get("series_name"),
            "has_cnsub": detail.get("has_cnsub", movie.get("has_cnsub")),
            "in_emby": movie.get("in_emby"),
            "actors": [{"id": a.get("id"), "name": a.get("name"), "avatar_url": a.get("avatar_url")}
                       for a in (detail.get("actors") or [])],
            "tags": [t.get("name") for t in (detail.get("tags") or [])],
        },
        "magnets": magnets,
        "share_info": None,
    }


def _local_magnet_items(code: str, limit: int,
                        javdb_movie_id: Any | None = None) -> list[dict]:
    """读取 MOMO 本地磁力索引；只接受番号完全一致且含磁力链接的条目。"""
    params: dict[str, Any] = {"limit": max(1, min(limit, 30))}
    if javdb_movie_id:
        params["javdb_movie_id"] = javdb_movie_id
    try:
        payload = _get(
            f"/api/magnets/search-with-fallback/{code}",
            params,
            attempts=1,
        )
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] local magnets failed code={code}: {exc}")
        return []

    items = payload.get("magnets") or []
    if not items and isinstance(payload.get("data"), dict):
        items = payload["data"].get("magnets") or []
    target = _norm_code(code)
    exact: list[dict] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        if _norm_code(str(item.get("code") or "")) != target:
            continue
        if not any(
            isinstance(uri, str) and uri.startswith("magnet:")
            for uri in (item.get("magnets") or [])
        ):
            continue
        exact.append(item)
        if len(exact) >= params["limit"]:
            break
    return exact


def _movie_from_local_items(code: str, items: list[dict]) -> dict:
    first = items[0] if items else {}
    candidates = [first.get("cover_url"), first.get("thumb_url")]
    images = first.get("images")
    if isinstance(images, list):
        candidates.extend(images)
    elif isinstance(images, str):
        candidates.append(images)
    covers = [
        str(url).strip()
        for url in candidates
        if url and _cover_allowed(str(url).strip())
    ]
    return {
        "id": first.get("id"),
        "number": first.get("code") or code,
        "title": first.get("title"),
        "cover_url": covers[0] if covers else None,
        "thumb_url": covers[1] if len(covers) > 1 else None,
        "release_date": first.get("published_at") or first.get("created_at"),
        "in_emby": any(bool(item.get("in_emby")) for item in items),
    }


def _fetch_full(code: str, limit: int = 10) -> dict:
    """拿**完整**数据（含磁力链），带缓存。返回值直接进缓存，调用方不要就地改它。"""
    key = code.lower()
    cached = _cache_get(key)
    if cached is not None:
        return cached

    local_items = _local_magnet_items(code, limit)
    if local_items:
        payload = {
            "status": "success",
            "data": _normalize(_movie_from_local_items(code, local_items), {}, local_items),
        }
        _cache_put(key, payload)
        return payload

    try:
        search = _get("/api/javdb/search/movies", {"keyword": code, "limit": 8})
    except Exception as exc:
        raise RuntimeError(
            f"本地磁力索引没有 {code}，且 JavDB 查询失败：{exc}"
        ) from exc
    movies = ((search.get("data") or {}).get("movies")) or []
    movie = _pick_movie(movies, code)
    if not movie:
        payload = {"status": "success", "data": {"code": code, "movie": None, "magnets": []}}
        _cache_put(key, payload)
        return payload

    mid = movie.get("id")

    detail: dict = {}
    try:
        d = _get(f"/api/javdb/movies/{mid}")
        detail = ((d.get("data") or {}).get("movie")) or {}
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] detail failed id={mid}: {exc}")

    fallback: list[dict] = []
    # MOMO 的备用列表包含论坛来源、规范名称和体积；即使 JavDB 详情已有磁力，
    # 也必须读取并优先使用它，否则用户只能看到一条名称不完整的详情磁力。
    fallback = _local_magnet_items(code, limit, javdb_movie_id=mid)

    normalized_detail = detail
    if fallback:
        normalized_detail = dict(detail)
        normalized_detail["magnets"] = []
    payload = {"status": "success", "data": _normalize(movie, normalized_detail, fallback)}
    _cache_put(key, payload)
    return payload


def _mask(payload: dict, uid: str | None) -> dict:
    """按调用者的解锁状态决定是否吐出磁力链。

    ⚠️ 这是**服务端**的付费墙：未解锁时直接把 `magnets` 清空，只留 `magnet_count`。
    绝不依赖前端隐藏 —— 那样 F12 就能白嫖。
    """
    data = payload.get("data")
    if not isinstance(data, dict):
        return payload

    magnets = data.get("magnets") or []
    code = _norm_code(data.get("code") or "")
    unlocked = False
    balance = 0
    if uid:
        try:
            conn = _db()
            try:
                unlocked = _is_unlocked(conn, uid, code)
                balance = _balance(conn, uid)
            finally:
                conn.close()
        except Exception:
            pass

    out_data = dict(data)
    out_data["magnet_count"] = len(magnets)
    out_data["unlocked"] = unlocked
    out_data["logged_in"] = bool(uid)
    out_data["balance"] = balance
    out_data["unlock_cost"] = _price_for(uid) if uid else _base_price()
    if not unlocked:
        out_data["magnets"] = []

    out = dict(payload)
    out["data"] = out_data
    return out


# ---------------------------------------------------------------- 入库质量索引（115 / CMS）
#
# ## 为什么数据源是 CMS 而不是 MOMO 的 PostgreSQL（2026-09-12 全库实测）
#
# 需求是「番号是否已入库 + 入库质量（分辨率 / 文件大小 / 中文字幕）」。
# 最初想接 MOMO 的 PG，但把 sehuatang_db 扫了一遍，**分辨率在那里根本不存在**：
#
#     emby_items.resolution                     159 / 159  全 NULL
#     emby_items.name  含 4K/2160/1080 标记      0 条
#     emby_items.source_path 含画质标记          0 条（路径是干净的 /media/links/小姐姐（刮削）/CODE/CODE.strm）
#     magnet_links.resolution                   0 / 436772
#     javdb_subscription_push_history.resolution 896 / 2572595（0.03%）
#     agaghhh_4k_index / agaghhh_subtitle_records  空表
#     emby_movie_metadata(7884) / javdb_movie_cache(2913)  无 resolution 字段
#     → PG 里唯一可用的画质类字段是 emby_items.has_chinese_subtitle（57 true / 102 false）
#
# 而 **cloud-media-sync 的 cms-online.db**（115 → strm 的索引，22.4 万行）里，
# 文件名/路径**直接编码了画质**，且 size 字段对媒体文件 100% 填充：
#
#     /115/小姐姐/SONE-329-C.mp4            -C  = 中字
#     /115/小姐姐/START-094-UC.mp4          -UC = 无码中字
#     /115/小姐姐/CAWD-731_4K.mkv            4K
#     /115/小姐姐/MIDV-822_[4K].mkv          4K
#     /115/小姐姐/FSHDTC-227_4KS.mkv         4K
#     /115/小姐姐/FSDSS-874.2024.2160p.…mkv  2160p
#     /115/小姐姐/日本/4K/…  /115/小姐姐/日本/中字/…   目录名也带标记
#
# 覆盖率（小姐姐库 10840 个媒体文件 / 6805 个番号）：
#     4K 979 个番号 · 显式 1080p 41 个 · 720p **0 个** · 其余无标记（常规 1080p 片源）
#     size 10840/10840 = 100%
#
# 与 Emby 已入库的 159 个番号交叉命中 114 个（71.7%）；未命中主要是素人号命名差异。
#
# ## 为什么不用改 compose
#
# emby-pulse 的 compose **本来就挂了** `- /volume2/docker/cms/config:/cms-config:rw`，
# 所以直接读 `/cms-config/cms-online.db` 即可，Python 内置 sqlite3 就够
# （容器里没有任何 PG 驱动：psycopg2/psycopg/asyncpg/pg8000/sqlalchemy 全无）。
#
# ## 两个硬约束
#
# 1) **权限**：应用以 embyuser(uid 999) 运行，而 cms-online.db 原本在 999 视角下是 750
#    （NAS 文件系统的模式合成行为：同一文件 root 看到 777、999 看到 750）→ 读不了。
#    必须 `chmod 644 /cms-config/cms-online.db{,-wal,-shm}`。db 是就地更新、不重建，
#    权限会持久生效；-wal/-shm 由 CMS 就地创建，默认即可读。
#
# 2) **性能**：全表扫描实测 1.7s（mode=ro）/ 0.28s（immutable=1），
#    **绝不能放在请求路径上裸跑** —— 构建一次内存索引 + TTL 缓存，
#    并用 asyncio.to_thread 丢到线程池，避免阻塞事件循环。
#
# 打开方式优先 `mode=ro`（读 WAL，数据新鲜，实测 224129 行）；
# 失败时退 `immutable=1`（忽略 WAL 尾部，实测滞后 17 行，但一定能打开）。
# `nolock=1` 实测**不可用**。
CMS_DB_PATH = os.environ.get("EP_CMS_DB") or "/cms-config/cms-online.db"
CMS_INDEX_TTL = 600.0        # 正常索引 10 分钟重建一次
CMS_INDEX_TTL_ERR = 120.0    # 构建失败/空索引时的重试间隔（别把错误路径打成热路径）
CMS_JAV_LIKE = "%小姐姐%"     # 只索引 JAV 库，避免影视剧文件名造成假阳性
CMS_GB = 1073741824.0

# 番号形态：必须允许 `200GANA-3270` / `259LUXU-1892` 这类「数字前缀 + 字母」的素人番号，
# 也必须允许 `FC2-1192061` 这种「字母段里夹数字」的形态。
# ⚠️ 第一版写成 [A-Za-z]{2,7}，结果 200GANA-3270 被切成 GANA-3270、FC2-1192061 完全匹配不上，
# 与 Emby 里的番号对不上 —— 交叉验证时 159 个番号只命中 114 个。
_CMS_CODE_RE = re.compile(r"([0-9]{0,4}[A-Za-z]{2,7}[0-9]{0,2})[-_ ]?([0-9]{2,7})")
_CMS_4K_RE = re.compile(r"2160p|(?:^|[^a-z0-9])4k", re.I)
_CMS_1080_RE = re.compile(r"1080p", re.I)
_CMS_UC_RE = re.compile(r"-uc(?=\.|$)", re.I)
_CMS_C_RE = re.compile(r"-c(?=\.|$)", re.I)

_CMS_LOCK = threading.Lock()
_CMS_STATE: dict[str, Any] = {"index": None, "built_at": 0.0, "error": "", "count": 0}


def _code_key(code: str) -> str:
    """番号归一化成索引 key：只留字母数字。

    这样 `abc_123` / `ABC-123` / `FC2-PPV-2486345` / `FC2PPV-2486345` 都落到同一个 key。
    索引侧和查询侧用**同一套规则**，就不会因为写法差异漏匹配
    （`_norm_code()` 只处理连字符，处理不了素人号的前缀差异）。
    """
    return re.sub(r"[^A-Z0-9]", "", (code or "").upper())


def _code_keys(name: str) -> list[str]:
    """从一个文件名（或查询串）里抽出**所有**可能的番号 key。

    为什么不是「取第一个匹配」——115 里的文件名经常带站点/论坛前缀，第一个匹配往往是垃圾：
        hhd800.com@200GANA-3270.mp4  → 第一个匹配是 HHD-800（站点名），真番号在后面
        489155.com@348NTR-098-U.mp4  → 真番号是 NTR-098，348 是论坛编号前缀
        534IND-020/534IND-020.mp4    → 真番号是 IND-020，534 是论坛编号前缀
    实测：只取第一个匹配时，Emby 已入库的 159 个番号里有 41 个查不到质量；
    改成「全收 + 去掉数字前缀再补一个」后剩 8 个。

    最后 8 个里有 7 个是 FC2 素人号，两边命名不同：
        115 文件名  FC2PPV-1192061.mp4
        Emby/MOMO   FC2-1192061
    中间的 `PPV` 对不上，所以对 **≥6 位的数字尾**再补一个 `#尾号` 兜底 key。
    实测小姐姐库里 6+ 位尾号只有 67 个、且**没有任何一个被不同的字母段共用**，
    所以这个兜底不会误判（7 位数字本身就有足够区分度）。

    多余的 key 是无害的（查询走精确匹配），漏 key 才会让徽标不显示。
    """
    keys: list[str] = []
    for m in _CMS_CODE_RE.finditer(name or ""):
        head, tail = m.group(1), m.group(2)
        keys.append(_code_key(f"{head}-{tail}"))
        bare = re.sub(r"^[0-9]+", "", head)
        if bare != head and len(bare) >= 2:
            keys.append(_code_key(f"{bare}-{tail}"))
        if len(tail) >= 6:
            keys.append("#" + tail)
    return [k for k in keys if k]


def _cms_quality(path: str) -> tuple[str, bool, str | None]:
    """从 115 路径推断 (分辨率, 分辨率是否只是推断, 字幕)。"""
    s = (path or "").lower()
    if _CMS_4K_RE.search(s) or "/4k/" in s:
        res, assumed = "4K", False
    elif _CMS_1080_RE.search(s):
        res, assumed = "1080p", False
    else:
        # 实测小姐姐库 720p 出现 0 次、只有 41 条显式 1080p —— 其余无标记的都是常规 1080p 片源。
        # 所以推断为 1080p，但置 assumed=True，让前端能标注「按文件名推断」，不假装是硬数据。
        res, assumed = "1080p", True

    if _CMS_UC_RE.search(s):
        cnsub: str | None = "无码中字"
    elif _CMS_C_RE.search(s) or "/中字/" in path:
        cnsub = "中字"
    else:
        cnsub = None
    return res, assumed, cnsub


def _build_cms_index() -> dict[str, dict]:
    """扫描 cms-online.db 的小姐姐库，建 `{code_key: 质量}` 索引。"""
    out: dict[str, dict] = {}
    for mode in ("ro", "ro&immutable=1"):
        uri = f"file:{CMS_DB_PATH}?mode={mode}"
        try:
            conn = sqlite3.connect(uri, uri=True, timeout=15.0)
            try:
                rows = conn.execute(
                    "SELECT full_y_path, size FROM cloud_data"
                    " WHERE is_dir=0 AND full_y_path LIKE ?",
                    (CMS_JAV_LIKE,)).fetchall()
            finally:
                conn.close()
        except Exception as exc:
            logger.warning(f"[EP-CODE-SEARCH] cms open failed ({mode}): "
                           f"{type(exc).__name__}: {exc}")
            continue

        for path, size in rows:
            name = os.path.basename(path or "")
            keys = _code_keys(name)
            if not keys:
                continue
            res, assumed, cnsub = _cms_quality(path)
            try:
                gb = int(size or 0) / CMS_GB
            except Exception:
                gb = 0.0

            # 一个文件可能命中多个 key（站点前缀 + 真番号），每个 key 都吃到这份质量
            for key in keys:
                cur = out.get(key)
                if cur is None:
                    out[key] = {"resolution": res, "resolution_assumed": assumed,
                                "cnsub": cnsub, "size_gb": round(gb, 2),
                                "files": 1, "file": name}
                    continue
                # 同一番号多版本时取「最好」的那份：4K 优先、无码中字优先、体积取最大
                cur["files"] += 1
                if res == "4K" and cur["resolution"] != "4K":
                    cur["resolution"], cur["resolution_assumed"] = "4K", False
                if cnsub == "无码中字" or (cnsub and not cur["cnsub"]):
                    cur["cnsub"] = cnsub
                if gb > cur["size_gb"]:
                    cur["size_gb"], cur["file"] = round(gb, 2), name
        return out
    return out


def _cms_index_blocking(force: bool = False) -> dict[str, dict]:
    """带 TTL 的索引获取。**同步阻塞**，调用方必须丢进线程池。

    构建期间持锁，避免 TTL 到期时多个请求同时触发全表扫描（踩踏）。
    """
    with _CMS_LOCK:
        now = time.time()
        ttl = CMS_INDEX_TTL_ERR if _CMS_STATE["error"] else CMS_INDEX_TTL
        if (not force and _CMS_STATE["index"] is not None
                and now - _CMS_STATE["built_at"] < ttl):
            return _CMS_STATE["index"]
        try:
            idx = _build_cms_index()
            _CMS_STATE["index"] = idx
            _CMS_STATE["count"] = len(idx)
            _CMS_STATE["error"] = "" if idx else "索引为空"
            logger.info(f"[EP-CODE-SEARCH] cms index built: {len(idx)} codes")
        except Exception as exc:
            _CMS_STATE["index"] = _CMS_STATE["index"] or {}
            _CMS_STATE["error"] = f"{type(exc).__name__}: {exc}"
            logger.warning(f"[EP-CODE-SEARCH] cms index build failed: {exc}")
        _CMS_STATE["built_at"] = time.time()
        return _CMS_STATE["index"]


def _warm_cms_index() -> None:
    """启动时预热（后台线程）。这样第一个请求也不用等 1.7s 的全表扫描。"""
    try:
        idx = _cms_index_blocking()
        logger.info(f"[EP-CODE-SEARCH] cms index warm: {len(idx)} codes"
                    f"{' / ' + _CMS_STATE['error'] if _CMS_STATE['error'] else ''}")
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] cms index warm failed: {exc}")


async def _attach_library(payload: dict) -> None:
    """按番号并入 `data.library`。

    ⚠️ 这一步是**增值信息，不是主流程** —— 索引挂了也绝不能让搜索失败，
    所以异常一律吞掉只记日志。也正因如此它放在 `_mask()` **之后**：
    `_mask` 的入参 `full` 是带缓存的，把 library 塞进去会被缓存 30 分钟，
    而 115 的入库情况是持续变化的，必须每次实时查。
    """
    data = payload.get("data")
    if not isinstance(data, dict):
        return
    raw = data.get("code") or ""
    # 多候选：MOMO 返回的番号写法与 115 文件名写法不一定一致
    # （`FC2-PPV-2486345` vs 文件名里的 `FC2PPV-2486345` / `2PPV-2486345`），
    # 用和索引侧同一套抽取规则生成候选，逐个精确匹配。
    cands: list[str] = []
    for k in [_code_key(raw)] + _code_keys(raw):
        if k and k not in cands:
            cands.append(k)
    if not cands:
        return
    try:
        index = await asyncio.to_thread(_cms_index_blocking)
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] cms index unavailable: {exc}")
        return
    hit = next((index[k] for k in cands if k in index), None)
    if not hit:
        data["library"] = {"in_library": False}
        return
    data["library"] = {"in_library": True, **hit}


# ---------------------------------------------------------------- 封面代理
#
# 为什么必须服务端代理（2026-09-12 实测）：
#   1) 封面在 JavDB 的 CDN（c0.jdbstatic.com）。**默认 UA 会被 Cloudflare 拦成 403**
#      （容器内 httpx/urllib 实测 403），必须伪装浏览器 UA + Referer 才拿得到 200。
#   2) 客户端到该 CDN 的可达性因设备/网络而异（实测 NAS 宿主直连 000、容器内 200）。
#      走站内同源就与客户端网络无关，还顺带避开 CSP / 广告拦截 / 防盗链。
#   3) 同源 + 服务端缓存 → 少打 CDN、首屏更快。
#
# 安全：**只接受编号，不接受任意 URL** —— 目标地址由服务端从 MOMO 返回的数据里取，
# 并再过一道域名白名单，杜绝把它当成开放图片代理（SSRF / 白嫖流量）。
COVER_TTL = 86400.0                      # 封面基本不变，缓存 1 天
COVER_MAX = 300                          # 条数上限（约 300 × 200KB ≈ 60MB）
COVER_MAX_BYTES = 8 * 1024 * 1024        # 单张上限，防超大文件打爆内存
COVER_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36")
COVER_ALLOW_HOSTS = ("jdbstatic.com", "javdb.com")

_COVER_STATE: dict[str, Any] = {"cache": {}}
_COVER_CLIENT: httpx.Client | None = None


def _cover_client() -> httpx.Client:
    """封面专用 Client。

    ⚠️ 必须**强制 IPv4**：容器内到 Cloudflare 的 **IPv6 路由不稳**，
    而 `c0.jdbstatic.com` 的 AAAA 记录排在 A 记录前面 —— httpx 会优先走 IPv6，
    表现为**间歇性** `ConnectError: [Errno 104] Connection reset by peer`
    （2026-09-12 实测：10 次里 3~5 次失败）。
    `local_address="0.0.0.0"` 会把本地 socket 绑成 IPv4 → 强制走 A 记录，
    实测 10/10 成功。`retries` 再加一层保险。
    """
    global _COVER_CLIENT
    if _COVER_CLIENT is None:
        _COVER_CLIENT = httpx.Client(
            transport=httpx.HTTPTransport(local_address="0.0.0.0", retries=2),
            timeout=20.0,
            trust_env=False,          # 容器内访问外网，别被 HTTP_PROXY 劫持
            follow_redirects=True,
            headers={
                "User-Agent": COVER_UA,
                "Referer": "https://javdb.com/",
                "Accept": "image/avif,image/webp,image/*,*/*;q=0.8",
            },
        )
    return _COVER_CLIENT


def _cover_allowed(url: str) -> bool:
    """域名白名单 —— 防止本接口被当成任意 URL 的图片代理。"""
    try:
        from urllib.parse import urlparse
        u = urlparse(url or "")
    except Exception:
        return False
    if u.scheme not in ("http", "https"):
        return False
    host = (u.hostname or "").lower()
    if not host:
        return False
    return any(host == h or host.endswith("." + h) for h in COVER_ALLOW_HOSTS)


def _cover_get(url: str) -> tuple[bytes, str] | None:
    """取封面字节（带缓存）。失败返回 None，由调用方决定降级。"""
    with _LOCK:
        hit = _COVER_STATE["cache"].get(url)
    if hit and hit[0] > time.time():
        return hit[1], hit[2]

    try:
        r = _cover_client().get(url)
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] cover fetch failed {url}: {type(exc).__name__}: {exc}")
        return None
    if r.status_code != 200:
        logger.warning(f"[EP-CODE-SEARCH] cover HTTP {r.status_code} {url}")
        return None
    body = r.content
    if not body or len(body) > COVER_MAX_BYTES:
        logger.warning(f"[EP-CODE-SEARCH] cover size rejected ({len(body)}B) {url}")
        return None
    ctype = (r.headers.get("content-type") or "image/jpeg").split(";")[0].strip().lower()
    if not ctype.startswith("image/"):
        ctype = "image/jpeg"

    with _LOCK:
        cache = _COVER_STATE["cache"]
        cache[url] = (time.time() + COVER_TTL, body, ctype)
        if len(cache) > COVER_MAX:
            for k in sorted(cache, key=lambda k: cache[k][0])[: len(cache) - COVER_MAX]:
                cache.pop(k, None)
    return body, ctype


async def code_search_cover(request: Request, code: str = "", size: str = "big"):
    """封面/缩略图代理。`size=small` 优先走缩略图，取不到自动退大图。

    客户端只管请求 `/api/requests/code-search/cover?code=XXX`，URL 由服务端决定。
    """
    code = (code or "").strip()
    if not CODE_RE.match(code):
        return Response(status_code=404)

    try:
        full = _fetch_full(code)
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] cover detail failed code={code}: {exc}")
        return Response(status_code=502)

    movie = ((full.get("data") or {}).get("movie")) or {}

    urls: list[str] = []
    if size == "small" and movie.get("thumb_url"):
        urls.append(movie["thumb_url"])
    if movie.get("cover_url"):
        urls.append(movie["cover_url"])
    urls = [u for u in urls if _cover_allowed(u)]

    for u in urls:
        got = _cover_get(u)
        if got:
            body, ctype = got
            return Response(
                content=body,
                media_type=ctype,
                # 客户端也缓存一天；封面基本不变
                headers={"Cache-Control": "public, max-age=86400"},
            )

    if urls:
        # 服务端拿不到（如 CDN 临时抽风）就退回让浏览器直连 —— 比裂图好
        return RedirectResponse(urls[-1], status_code=302)
    return Response(status_code=404)


async def code_search(request: Request, code: str = "", limit: int = 10) -> dict:
    code = (code or "").strip()
    if not CODE_RE.match(code):
        return {"status": "error", "message": "不是合法的编号格式"}

    try:
        full = _fetch_full(code, limit)
    except Exception as exc:
        logger.warning(f"[EP-CODE-SEARCH] failed code={code} {type(exc).__name__}: {exc}")
        return {"status": "error", "message": f"编号搜索失败：{exc}"}

    try:
        user = get_current_user(request)
    except Exception:
        user = None
    out = _mask(full, getattr(user, "user_id", None))
    # 番号级入库质量徽标（数据来自 115 索引，与 MOMO 无关）
    await _attach_library(out)
    return out


# ---------------------------------------------------------------- 解锁路由

class UnlockBody(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    movie_id: str = Field(default="", max_length=64)
    title: str = Field(default="", max_length=200)


async def code_search_unlock_state(request: Request, code: str = "",
                                   user: CurrentUser = Depends(require_login)) -> dict:
    code = _norm_code(code)
    if not CODE_RE.match(code):
        return {"status": "error", "message": "不是合法的编号格式"}
    return {"status": "success", "data": _quote(user.user_id, code)}


async def code_search_unlock(body: UnlockBody, request: Request,
                             user: CurrentUser = Depends(require_login)) -> dict:
    code = _norm_code(body.code)
    if not CODE_RE.match(code):
        return {"status": "error", "message": "不是合法的编号格式"}
    try:
        return _do_unlock(user.user_id, user.username, code, body.movie_id, body.title)
    except Exception as exc:
        logger.error(f"[EP-CODE-SEARCH] unlock failed user={user.user_id} code={code}: {exc}")
        return {"status": "error", "code": "INTERNAL", "message": f"解锁失败：{exc}"}


class PushBody(BaseModel):
    code: str = Field(min_length=1, max_length=64)
    magnet_url: str = Field(default="", max_length=2048)
    hash: str = Field(default="", max_length=64)
    title: str = Field(default="", max_length=200)


async def code_search_push(body: PushBody, request: Request,
                           user: CurrentUser = Depends(require_login)) -> dict:
    """一键入库：站点做校验 + 转发，真正入库由 MOMO（CloudDrive2 → 115）执行。"""
    code = _norm_code(body.code)
    if not CODE_RE.match(code):
        return {"status": "error", "message": "不是合法的编号格式"}

    uid = user.user_id
    _ensure_schema_once()

    # 1) 必须已解锁（付费墙同时管住「看」和「推」）
    conn = _db()
    try:
        unlocked = _is_unlocked(conn, uid, code)
        balance = _balance(conn, uid)
    finally:
        conn.close()
    if not unlocked:
        return {"status": "error", "code": "LOCKED",
                "message": f"请先解锁 {code} 的磁力链",
                "data": {"unlocked": False, "cost": _price_for(uid), "balance": balance}}

    # 2) 取完整磁力列表（有缓存；冷番号可能 ~17s）
    try:
        full = _fetch_full(code)
    except Exception as exc:
        return {"status": "error", "message": f"取磁力列表失败：{exc}"}

    # 3) 校验这条磁力确实属于该番号 —— 防「拿站点当任意资源离线代理」
    magnet = _find_magnet(full, body.magnet_url, body.hash)
    if magnet is None:
        return {"status": "error", "code": "MAGNET_NOT_FOUND",
                "message": "这条磁力不在该编号的搜索结果里"}

    # 4) 交给 MOMO
    title = (body.title or magnet.get("name") or code).strip()
    try:
        return _do_push(uid, user.username, code, magnet, title)
    except Exception as exc:
        logger.error(f"[EP-CODE-SEARCH] push failed user={uid} code={code}: {exc}")
        return {"status": "error", "code": "INTERNAL", "message": f"入库失败：{exc}"}


# ---------------------------------------------------------------- 安装

_ROUTES = (
    ("/api/requests/code-search", code_search, ["GET"]),
    ("/api/requests/code-search/cover", code_search_cover, ["GET"]),
    ("/api/requests/code-search/unlock-state", code_search_unlock_state, ["GET"]),
    ("/api/requests/code-search/unlock", code_search_unlock, ["POST"]),
    ("/api/requests/code-search/push", code_search_push, ["POST"]),
)


def _drop_routes(app: Any, path: str) -> int:
    from fastapi.routing import APIRoute
    routes = list(getattr(app.router, "routes", []) or [])
    kept = [r for r in routes if not (isinstance(r, APIRoute) and r.path == path)]
    removed = len(routes) - len(kept)
    if removed:
        app.router.routes = kept
    return removed


def install_momo_code_search(app: Any | None = None) -> bool:
    try:
        if app is None:
            from app.main import app as app  # type: ignore[no-redef]

        ensure_unlock_schema()

        # 固定路径，无 {path} 参数路由 → 不存在互相遮蔽的问题。
        # 先移除同路径旧路由再 add，保证重复 install 也不会出现两条。
        for path, handler, methods in _ROUTES:
            _drop_routes(app, path)
            app.add_api_route(path, handler, methods=methods, include_in_schema=False)

        # 预热 115 入库质量索引（后台线程，不阻塞启动）。
        # 实测冷构建要 1.7s，预热后第一个请求就不用等。
        threading.Thread(target=_warm_cms_index, daemon=True,
                         name="ep-cms-index-warm").start()

        logger.info(f"[EP-CODE-SEARCH] installed {[p for p, _, _ in _ROUTES]} "
                    f"(unlock cost={_base_price()}, push_daily={_push_daily_limit()}, "
                    f"enabled={_unlock_enabled()}, cms_db={CMS_DB_PATH})")
        return True
    except Exception as exc:
        logger.error(f"[EP-CODE-SEARCH] install_failed: {exc}")
        return False
