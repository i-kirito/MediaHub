"""Compatibility shims for Starlette 1.x / FastAPI 0.135.

Starlette 1.0 removed ``Router.add_event_handler``.  FastAPI keeps
``router.on_startup`` / ``router.on_shutdown`` and still routes them through
its lifespan handler, so the old registration API can be restored faithfully
instead of rewriting every bytecode-only caller.
"""

from __future__ import annotations

import logging

logger = logging.getLogger("uvicorn")


def install() -> bool:
    from fastapi import FastAPI

    changed = False
    if getattr(FastAPI, "add_event_handler", None) is None:

        def add_event_handler(self, event: str, func) -> None:
            if event == "startup":
                self.router.on_startup.append(func)
            elif event == "shutdown":
                self.router.on_shutdown.append(func)
            else:
                raise ValueError(f"Unsupported event type: {event!r}")

        FastAPI.add_event_handler = add_event_handler  # type: ignore[attr-defined]
        logger.info("[EP-COMPAT] restored FastAPI.add_event_handler for Starlette 1.x")
        changed = True

    changed = _install_template_response_compat() or changed
    return changed


def _install_template_response_compat() -> bool:
    """Accept the legacy ``TemplateResponse(name, context)`` call style.

    Starlette 1.0 requires ``TemplateResponse(request, name, context)``.  The
    application (compiled bytecode) still calls the old positional form, which
    now makes the context dict the template name and raises
    ``TypeError: unhashable type: 'dict'``.  Normalise here instead of patching
    every call site.
    """

    from starlette.templating import Jinja2Templates

    current = Jinja2Templates.TemplateResponse
    if getattr(current, "_ep_legacy_compat", False):
        return False

    def TemplateResponse(self, *args, **kwargs):  # noqa: N802 - match API name
        name = None
        context = None
        extra = ()
        if args and isinstance(args[0], str):
            name = args[0]
            if len(args) > 1 and isinstance(args[1], dict):
                context = args[1]
                extra = args[2:]
            else:
                extra = args[1:]
        elif args or "request" in kwargs:
            return current(self, *args, **kwargs)
        elif isinstance(kwargs.get("name"), str):
            name = kwargs.pop("name")
            context = kwargs.pop("context", None)
        else:
            return current(self, *args, **kwargs)

        if name is None:
            return current(self, *args, **kwargs)

        request = kwargs.pop("request", None)
        if request is None and isinstance(context, dict):
            request = context.get("request")
        if request is None:
            return current(self, *args, **kwargs)

        kwargs.pop("context", None)
        return current(self, request, name, context or {}, *extra, **kwargs)

    TemplateResponse._ep_legacy_compat = True  # type: ignore[attr-defined]
    Jinja2Templates.TemplateResponse = TemplateResponse  # type: ignore[assignment]
    logger.info("[EP-COMPAT] enabled legacy TemplateResponse(name, context) support")
    return True


__all__ = ["install"]
