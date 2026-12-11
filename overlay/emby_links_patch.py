"""LAN-only web navigation; public notification addresses remain untouched."""
from urllib.parse import urlsplit, urlunsplit


def normalize_base(value):
    if not isinstance(value, str):
        return ""
    try:
        url = urlsplit(value.strip())
        if url.scheme not in ("http", "https") or not url.hostname or url.username or url.password:
            return ""
        _ = url.port  # Reject malformed ports before publishing a browser URL.
        path = url.path.rstrip("/")
        for suffix in ("/web/index.html", "/web"):
            if path.lower().endswith(suffix):
                path = path[:-len(suffix)].rstrip("/")
                break
        return urlunsplit((url.scheme, url.netloc, path, "", ""))
    except (ValueError, TypeError):
        return ""


def get_emby_link_base():
    import os
    from app.core.config import cfg
    # Prefer HTTPS LAN Emby domain for browser navigation; keep emby_host for backend API.
    override = normalize_base(os.environ.get("EP_EMBY_LINK_BASE", ""))
    return override or normalize_base(cfg.get("emby_host"))


def install_emby_links_patch(views):
    """Register the helper in existing AND subsequently-created Jinja environments.

    Routers such as plugins own Jinja2Templates instances separate from views.
    Every environment rendering layout.html must have the same LAN-only helper.
    This runs during application import, before HTTP requests are served.
    """
    import sys
    from jinja2 import Environment
    from jinja2.defaults import DEFAULT_NAMESPACE
    from starlette.templating import Jinja2Templates

    # Environment.__init__ copies DEFAULT_NAMESPACE. This also covers routers
    # and plugins creating their templates lazily after this installer runs.
    DEFAULT_NAMESPACE["ep_emby_link_base"] = get_emby_link_base
    environments = {}

    def remember(value):
        if isinstance(value, Jinja2Templates):
            value = value.env
        if isinstance(value, Environment):
            environments[id(value)] = value

    remember(views.templates)
    for name, module in tuple(sys.modules.items()):
        if module is None or not (name == "app" or name.startswith(("app.", "overlay."))):
            continue
        for value in tuple(vars(module).values()):
            remember(value)
    for environment in environments.values():
        environment.globals["ep_emby_link_base"] = get_emby_link_base
    return len(environments)
