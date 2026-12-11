from __future__ import annotations

import importlib
import inspect
import logging
import re
import sys
from functools import wraps
from types import CodeType, FunctionType, ModuleType
from typing import Any, Callable


logger = logging.getLogger(__name__)

_BRAND_RE = re.compile(
    r"(?<![A-Za-z0-9_])(?:EmbyPulse|Emby\s+Pulse)(?![A-Za-z0-9_])",
    re.IGNORECASE,
)
_URL_RE = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
_TECHNICAL_MARKERS = (
    "mediabrowser client=",
    "default_category",
    "mozilla/5.0",
)
_BRAND_TOKEN_MARKERS = (
    "x-embypulse-stale",
    "embypulseorchestrator",
    "embypulse-diagnostics",
    "embypulse-115-",
    "embypulse-studio",
    "embypulse-telegraph",
    "embypulse-telegramsource",
    "embypulse/1.0",
    "embypulse.",
    "embypulse:",
    "/backups/embypulse",
)
_TARGET_MODULES = {
    "app.core.security",
    "app.main",
    "app.routers.bot",
    "app.routers.pwa",
    "app.routers.system_tools",
    "app.routers.views",
    "app.services.bot_service",
    "app.services.config_health_service",
    "app.services.report_service",
    "app.services.user_bot_service",
}
_TARGET_FUNCTIONS = {
    ("app.routers.auth", "totp_setup"),
}
_INSTALL_ATTR = "_mediahub_branding_installed"


def _is_protected_brand_match(
    value: str, match: re.Match[str], protected_urls: tuple[tuple[int, int], ...]
) -> bool:
    if any(start <= match.start() < end for start, end in protected_urls):
        return True
    if match.group(0) == "embypulse":
        return True
    token_start = match.start()
    while token_start > 0 and value[token_start - 1] in "._:/-ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789":
        token_start -= 1
    token_end = match.end()
    while token_end < len(value) and value[token_end] in "._:/-ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789":
        token_end += 1
    token = value[token_start:token_end].lower()
    return any(marker in token for marker in _BRAND_TOKEN_MARKERS)


def _has_visible_brand(value: str) -> bool:
    lowered = value.lower()
    if any(marker in lowered for marker in _TECHNICAL_MARKERS):
        return False
    protected_urls = tuple(match.span() for match in _URL_RE.finditer(value))
    return any(
        not _is_protected_brand_match(value, match, protected_urls)
        for match in _BRAND_RE.finditer(value)
    )


def _replace_brand_text(value: str) -> str:
    """Replace product branding without changing compatibility identifiers."""

    if not _BRAND_RE.search(value):
        return value

    lowered = value.lower()
    if any(marker in lowered for marker in _TECHNICAL_MARKERS):
        return value

    protected_urls = tuple(match.span() for match in _URL_RE.finditer(value))

    def replace(match: re.Match[str]) -> str:
        if _is_protected_brand_match(value, match, protected_urls):
            return match.group(0)
        return "MediaHub"

    return _BRAND_RE.sub(replace, value)


def _replace_code_brand(code: CodeType) -> CodeType:
    changed = False
    constants: list[Any] = []
    for constant in code.co_consts:
        if isinstance(constant, CodeType):
            replacement = _replace_code_brand(constant)
            changed = changed or replacement is not constant
            constants.append(replacement)
        elif isinstance(constant, str):
            replacement = _replace_brand_text(constant)
            changed = changed or replacement != constant
            constants.append(replacement)
        else:
            constants.append(constant)
    if not changed:
        return code
    return code.replace(co_consts=tuple(constants))


def _patch_function(function: FunctionType) -> bool:
    if getattr(function, "__mediahub_branding_patched__", False):
        return False
    replacement = _replace_code_brand(function.__code__)
    if replacement is function.__code__:
        function.__mediahub_branding_patched__ = True
        return False
    try:
        function.__code__ = replacement
    except (TypeError, ValueError):
        logger.warning(
            "[MEDIAHUB-BRAND] function_patch_failed name=%s",
            getattr(function, "__qualname__", getattr(function, "__name__", "unknown")),
        )
        return False
    function.__mediahub_branding_patched__ = True
    return True


def _patch_descriptor(value: Any) -> bool:
    if isinstance(value, (classmethod, staticmethod)):
        return _patch_function(value.__func__)
    if isinstance(value, property):
        changed = False
        for accessor in (value.fget, value.fset, value.fdel):
            if accessor is not None:
                changed = _patch_function(accessor) or changed
        return changed
    if isinstance(value, FunctionType):
        return _patch_function(value)
    return False


def _patch_class(cls: type) -> int:
    changed = 0
    for value in vars(cls).values():
        changed += int(_patch_descriptor(value))
    return changed


def _patch_module(module: ModuleType) -> int:
    changed = 0
    for value in vars(module).values():
        if isinstance(value, FunctionType) and value.__module__ == module.__name__:
            changed += int(_patch_function(value))
        elif isinstance(value, type) and value.__module__ == module.__name__:
            changed += _patch_class(value)
    return changed


def _patch_plugin_instance(plugin: Any) -> int:
    changed = 0
    for attribute in ("name", "author", "description"):
        value = getattr(plugin, attribute, None)
        if isinstance(value, str):
            replacement = _replace_brand_text(value)
            if replacement != value:
                try:
                    setattr(plugin, attribute, replacement)
                    changed += 1
                except Exception:
                    pass
    changed += _patch_class(type(plugin))
    return changed


def _patch_plugin_registry() -> int:
    try:
        plugins = importlib.import_module("app.plugins")
    except Exception:
        return 0
    registry = getattr(plugins, "_registry", {})
    if not isinstance(registry, dict):
        return 0
    return sum(_patch_plugin_instance(plugin) for plugin in registry.values())


def _patch_loaded_modules() -> int:
    changed = 0
    for module_name, module in tuple(sys.modules.items()):
        if module is None or module_name == __name__:
            continue
        if module_name in _TARGET_MODULES or module_name.startswith("app.plugins."):
            changed += _patch_module(module)
    for module_name, function_name in _TARGET_FUNCTIONS:
        module = sys.modules.get(module_name)
        function = getattr(module, function_name, None) if module is not None else None
        if isinstance(function, FunctionType):
            changed += int(_patch_function(function))
    return changed


def _wrap_plugin_discovery() -> None:
    try:
        plugins = importlib.import_module("app.plugins")
    except Exception:
        return
    original = getattr(plugins, "discover_plugins", None)
    if not isinstance(original, FunctionType):
        return
    if getattr(original, "__mediahub_branding_wrapped__", False):
        return

    @wraps(original)
    def discover_plugins(*args: Any, **kwargs: Any) -> Any:
        result = original(*args, **kwargs)
        _patch_loaded_modules()
        _patch_plugin_registry()
        return result

    discover_plugins.__mediahub_branding_wrapped__ = True
    plugins.discover_plugins = discover_plugins

    # Keep existing ``from app.plugins import discover_plugins`` aliases in sync.
    for module in tuple(sys.modules.values()):
        if module is None:
            continue
        try:
            namespace = vars(module)
        except TypeError:
            continue
        for name, value in tuple(namespace.items()):
            if value is original:
                try:
                    setattr(module, name, discover_plugins)
                except Exception:
                    pass


def audit_loaded_brand_strings() -> list[tuple[str, str]]:
    """Return remaining non-technical brand literals in patched runtime code."""

    remaining: list[tuple[str, str]] = []

    def inspect_code(module_name: str, code: CodeType) -> None:
        for constant in code.co_consts:
            if isinstance(constant, CodeType):
                inspect_code(module_name, constant)
            elif isinstance(constant, str):
                if _has_visible_brand(constant):
                    remaining.append((module_name, constant[:300]))

    for module_name, module in tuple(sys.modules.items()):
        if module is None or module_name == __name__:
            continue
        if not (module_name in _TARGET_MODULES or module_name.startswith("app.plugins.")):
            continue
        for value in vars(module).values():
            if isinstance(value, FunctionType) and value.__module__ == module_name:
                inspect_code(module_name, value.__code__)
            elif isinstance(value, type) and value.__module__ == module_name:
                for member in vars(value).values():
                    if isinstance(member, (classmethod, staticmethod)):
                        inspect_code(module_name, member.__func__.__code__)
                    elif isinstance(member, property):
                        for accessor in (member.fget, member.fset, member.fdel):
                            if accessor is not None:
                                inspect_code(module_name, accessor.__code__)
                    elif isinstance(member, FunctionType):
                        inspect_code(module_name, member.__code__)
    return remaining


def install() -> bool:
    """Patch loaded bytecode-only modules and future plugin discovery."""

    already_installed = bool(getattr(install, _INSTALL_ATTR, False))
    changed = _patch_loaded_modules()
    if not already_installed:
        _wrap_plugin_discovery()
    changed += _patch_plugin_registry()
    setattr(install, _INSTALL_ATTR, True)
    remaining = audit_loaded_brand_strings()
    logger.info(
        "[MEDIAHUB-BRAND] installed changed=%s remaining_visible=%s",
        changed,
        len(remaining),
    )
    return not remaining
