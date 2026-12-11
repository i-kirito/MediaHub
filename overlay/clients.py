from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable


class Invalid115Client(ValueError):
    """Raised when a request does not resolve to one configured client."""


@dataclass(frozen=True, slots=True)
class Client115:
    """A public short ID mapped to one exact CMS ``app`` value."""

    id: str
    label: str
    cms_app: str


# Keep this order aligned with CMS' 115 account device selector.  Public
# requests and Telegram callbacks use only the stable short IDs; CMS app values
# are selected here on the server and are never accepted as arbitrary input.
CLIENTS_115: tuple[Client115, ...] = (
    Client115("c01", "115生活_网页端", "web"),
    Client115("c02", "115生活_苹果端", "ios"),
    Client115("c03", "115_苹果端", "115ios"),
    Client115("c04", "115生活_安卓端", "android"),
    Client115("c05", "115_安卓端", "115android"),
    Client115("c06", "115生活_苹果平板端", "ipad"),
    Client115("c07", "115_苹果平板端", "115ipad"),
    Client115("c08", "115管理_安卓端", "qandroid"),
    Client115("c09", "115管理_苹果端", "qios"),
    Client115("c10", "115管理_苹果平板端", "qipad"),
    Client115("c11", "115生活_Windows端", "os_windows"),
    Client115("c12", "115生活_macOS端", "os_mac"),
    Client115("c13", "115生活_Linux端", "os_linux"),
    Client115("c14", "115生活_微信小程序端", "wechatmini"),
    Client115("c15", "115生活_支付宝小程序", "alipaymini"),
    Client115("c16", "115_鸿蒙端", "harmony"),
)

DEFAULT_QR_CLIENT_ID = "c15"
DEFAULT_COOKIE_CLIENT_ID = "c04"
ALL_QR_CMS_APPS: tuple[str, ...] = tuple(
    client.cms_app for client in CLIENTS_115
)
# Cookie validity is checked through a device-independent 115 account endpoint.
# The selected app is only used as CMS' ``cookie_type``, so both binding modes
# can expose the same complete catalog.  Deployments may still explicitly
# restrict either mode through CMS_QR_DEVICES / CMS_COOKIE_DEVICES.
DEFAULT_COOKIE_CMS_APPS: tuple[str, ...] = ALL_QR_CMS_APPS

_BY_ID = {client.id: client for client in CLIENTS_115}
_BY_CMS_APP = {client.cms_app: client for client in CLIENTS_115}


def client_by_id(client_id: str) -> Client115:
    if not isinstance(client_id, str):
        raise Invalid115Client("unsupported 115 client")
    client = _BY_ID.get(client_id)
    if client is None:
        raise Invalid115Client("unsupported 115 client")
    return client


def client_by_legacy_app(app: str) -> Client115:
    """Resolve an old registration-template ``app`` through the same table."""

    if not isinstance(app, str):
        raise Invalid115Client("unsupported 115 client")
    client = _BY_CMS_APP.get(app)
    if client is None:
        raise Invalid115Client("unsupported 115 client")
    return client


def clients_for_apps(apps: Iterable[str]) -> tuple[Client115, ...]:
    allowed = {
        str(app)
        for app in apps
        if isinstance(app, str) and app in _BY_CMS_APP
    }
    return tuple(
        client for client in CLIENTS_115 if client.cms_app in allowed
    )


def resolve_client(
    *,
    client_id: str | None,
    legacy_app: str | None = None,
    allowed_apps: Iterable[str],
    default_client_id: str,
) -> Client115:
    """Resolve one request without trusting an arbitrary CMS ``app`` string."""

    selected: Client115 | None = None
    if client_id is not None:
        selected = client_by_id(client_id)
    if legacy_app is not None:
        legacy = client_by_legacy_app(legacy_app)
        if selected is not None and selected != legacy:
            raise Invalid115Client("conflicting 115 client selection")
        selected = legacy

    allowed = clients_for_apps(allowed_apps)
    if not allowed:
        raise Invalid115Client("no supported 115 clients are configured")
    if selected is None:
        default = client_by_id(default_client_id)
        selected = default if default in allowed else allowed[0]
    if selected not in allowed:
        raise Invalid115Client("unsupported 115 client")
    return selected
