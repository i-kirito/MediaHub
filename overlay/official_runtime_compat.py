"""Small runtime compatibility helpers; leave the upstream files unchanged."""
import logging
import sys


def install_official_runtime_compat():
    """The upstream user-operations error handler references an unbound logger.

    Supply that missing logger only. This keeps the existing retry/lifecycle
    code intact when Emby is temporarily unavailable and never changes auth,
    notifications, transactions, or task scheduling.
    """
    module = sys.modules.get('app.main')
    if module is not None and not hasattr(module, 'logger'):
        module.logger = logging.getLogger('uvicorn')
