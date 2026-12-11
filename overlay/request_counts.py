"""Shared request-list count semantics after quick-import expansion."""
from __future__ import annotations


def recount_request_rows(rows):
    """Recount every UI bucket after expansion/annotation, never retain stale keys."""
    rows = list(rows or [])
    count_keys = {str(value) for value in range(8)}
    count_keys.update({'all', 'new', 'update', 'overdue'})
    for row in rows:
        count_keys.add(str(int(row.get('status') or 0)))
    counts = {key: 0 for key in count_keys}
    for row in rows:
        status = str(int(row.get('status') or 0))
        counts[status] = counts.get(status, 0) + 1
    counts['all'] = len(rows)
    counts['new'] = sum(1 for row in rows if not bool(row.get('is_update')))
    counts['update'] = len(rows) - counts['new']
    counts['overdue'] = sum(1 for row in rows if bool(row.get('overdue')))
    return counts
