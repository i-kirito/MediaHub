"""Use granted analytics scope instead of a local account ID as an Emby ID."""
from .subaccount_read_permissions import _require_permission

def install():
    from app.routers import stats
    original = stats.resolve_user_id
    paths = {
        '/api/stats/top_movies': 'content',
        '/api/stats/user_details': 'details',
        '/api/stats/monthly_stats': 'details',
        '/api/stats/trend': 'details',
        '/api/stats/badges': 'details',
    }
    def resolve_user_id(request, user_id):
        permission = paths.get(request.url.path)
        if permission and request.session.get('user', {}).get('role') == 'sub_admin':
            _require_permission(request, permission)
            return user_id
        return original(request, user_id)
    stats.resolve_user_id = resolve_user_id
