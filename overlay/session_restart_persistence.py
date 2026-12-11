"""Keep valid database sessions across ordinary EmbyPulse restarts.

The vendor lifespan currently deletes every row from ``sessions`` before the
application starts.  Session cookies and signing keys are already durable, so
the broad deletion is the only reason every restart logs all users out.  This
patch changes that one startup statement to remove expired rows only.
"""

from __future__ import annotations

import inspect
import logging
import types
from typing import Any

logger = logging.getLogger("uvicorn")

_OLD_SQL = "DELETE FROM sessions"
_NEW_SQL = "DELETE FROM sessions WHERE expires_at <= CAST(strftime('%s','now') AS INTEGER)"
_OLD_PREFIX = "🔒 [安全] 容器启动已清理 "
_NEW_PREFIX = "🧹 [会话] 启动已清理 "
_OLD_SUFFIX = " 个 Session，所有账号需要重新登录"
_NEW_SUFFIX = " 个过期 Session，有效登录已保留"


def _replace_startup_cleanup(code: types.CodeType) -> types.CodeType:
    """Return a narrowly modified vendor lifespan code object.

    Any vendor layout change fails closed: the original code remains installed
    and startup stops rather than silently weakening or broadening the patch.
    """

    if code.co_name != "lifespan" or not (code.co_flags & inspect.CO_ASYNC_GENERATOR):
        raise RuntimeError("unexpected EmbyPulse lifespan code shape")
    if not str(code.co_filename).replace("\\", "/").endswith("app/main.py"):
        raise RuntimeError("unexpected EmbyPulse lifespan source")

    expected = (_OLD_SQL, _OLD_PREFIX, _OLD_SUFFIX)
    counts = {value: code.co_consts.count(value) for value in expected}
    if any(count != 1 for count in counts.values()):
        raise RuntimeError(f"session cleanup constants changed: counts={list(counts.values())}")

    replacements = {
        _OLD_SQL: _NEW_SQL,
        _OLD_PREFIX: _NEW_PREFIX,
        _OLD_SUFFIX: _NEW_SUFFIX,
    }
    constants = tuple(replacements.get(value, value) for value in code.co_consts)
    patched = code.replace(co_consts=constants)
    if _OLD_SQL in patched.co_consts or patched.co_consts.count(_NEW_SQL) != 1:
        raise RuntimeError("session cleanup replacement verification failed")
    return patched


def _references_function(root: Any, target: Any, *, max_nodes: int = 4096) -> bool:
    """Confirm the installed Starlette/FastAPI lifespan chain reaches target.

    Every ``include_router`` wraps the previous lifespan in another merged
    closure.  EmbyPulse has enough routers to exceed the former recursion depth
    of 12.  Walk the complete callable closure graph iteratively, while keeping
    a strict node limit and identity set so a malformed or cyclic wrapper fails
    closed without hanging startup.
    """

    if max_nodes < 1:
        return False
    pending = [root]
    seen: set[int] = set()
    while pending and len(seen) < max_nodes:
        value = pending.pop()
        if value is target:
            return True
        marker = id(value)
        if marker in seen:
            continue
        seen.add(marker)

        wrapped = getattr(value, "__wrapped__", None)
        if callable(wrapped):
            pending.append(wrapped)
        partial_func = getattr(value, "func", None)
        if callable(partial_func):
            pending.append(partial_func)
        bound_func = getattr(value, "__func__", None)
        if callable(bound_func):
            pending.append(bound_func)
        for cell in getattr(value, "__closure__", None) or ():
            try:
                child = cell.cell_contents
            except ValueError:
                continue
            if callable(child):
                pending.append(child)
    return False


def install_session_restart_persistence(app: Any, lifespan_wrapper: Any) -> bool:
    """Install once, before the ASGI lifespan starts.

    An unknown vendor shape keeps the original all-session cleanup and lets the
    application start.  The candidate deployment verifier separately requires
    the state to be ``installed`` before this release can be accepted.
    """

    if getattr(app.state, "ep_session_restart_persistence", None) == "installed":
        return True
    try:
        raw = getattr(lifespan_wrapper, "__wrapped__", None)
        code = getattr(raw, "__code__", None)
        if not callable(raw) or not isinstance(code, types.CodeType):
            raise RuntimeError("EmbyPulse lifespan wrapper is not patchable")
        if not _references_function(lifespan_wrapper, raw):
            raise RuntimeError("EmbyPulse lifespan wrapper no longer references its raw function")
        active_context = getattr(getattr(app, "router", None), "lifespan_context", None)
        if not _references_function(active_context, lifespan_wrapper):
            raise RuntimeError("active ASGI lifespan no longer references EmbyPulse lifespan")
        patched = _replace_startup_cleanup(code)
    except Exception as exc:
        app.state.ep_session_restart_persistence = "unsupported"
        logger.error("[EP-SESSION] restart persistence unsupported; vendor cleanup retained: %s", exc)
        return False

    raw.__code__ = patched
    app.state.ep_session_restart_persistence = "installed"
    logger.info("[EP-SESSION] restart persistence installed; startup removes expired sessions only")
    return True


def install(app: Any) -> bool:
    from app.main import lifespan

    return install_session_restart_persistence(app, lifespan)
