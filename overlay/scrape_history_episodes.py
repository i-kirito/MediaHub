"""Episode progress for grouped history; bounded, persistent TMDB read cache."""
import fcntl
import logging
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

import requests

DAY = 86400
CATALOG_INTERVAL = 600
BATCH_SIZE = 8
WORKERS = 2
log = logging.getLogger(__name__)


def integer(value, minimum=0):
    # Reject booleans/floats and malformed metadata instead of inventing counts.
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        return None
    try:
        parsed = int(value)
        return parsed if parsed >= minimum and str(parsed) == str(value) else None
    except (ValueError, TypeError):
        return None


def unique_episodes(rows):
    seasons = defaultdict(list)
    unknown = 0
    for row in rows:
        if row['kind'] != 'Episode' or not row['item_id'] or row['state'] in {'removed', 'unindexed'}:
            continue
        season, start = integer(row['season']), integer(row['episode'], 1)
        if season == 0:
            continue  # TMDB's series episode total excludes specials.
        if season is None or start is None:
            unknown += 1
            continue
        end = start if row['episode_end'] is None else integer(row['episode_end'], start)
        if end is None:
            unknown += 1
            continue
        seasons[season].append((start, end))
    count = 0
    # Merge ranges rather than allocating every episode (also handles multi-episode files).
    for ranges in seasons.values():
        previous = 0
        for start, end in sorted(ranges):
            count += max(0, end - max(start - 1, previous))
            previous = max(previous, end)
    return count, unknown


class EpisodeTotals:
    def __init__(self, history):
        self.history = history
        with history.db() as c:
            c.execute('''CREATE TABLE IF NOT EXISTS history_episode_totals (
              tmdb TEXT PRIMARY KEY, total INTEGER, checked_at REAL NOT NULL DEFAULT 0,
              next_at REAL NOT NULL DEFAULT 0, requested_at REAL NOT NULL,
              error TEXT NOT NULL DEFAULT '')''')
            columns = {r['name'] for r in c.execute('PRAGMA table_info(history_episode_totals)')}
            for column in ('catalog_seen', 'queued_at'):
                if column not in columns:
                    c.execute('ALTER TABLE history_episode_totals ADD COLUMN ' + column + ' REAL NOT NULL DEFAULT 0')
            c.execute('CREATE INDEX IF NOT EXISTS history_episode_totals_due ON history_episode_totals(next_at,queued_at)')
            c.execute("CREATE INDEX IF NOT EXISTS history_episode_catalog ON observations(server,library_id,tmdb) WHERE kind='Series' AND item_id!='' AND state NOT IN ('removed','unindexed')")

    def describe(self, c, server, library, identity):
        # Deliberately no page, query or status filter: progress covers the whole work.
        rows = c.execute('''SELECT kind,item_id,season,episode,state,tmdb,
          json_extract(snapshot,'$.IndexNumberEnd') episode_end
          FROM grouped_observations_v1 WHERE server=? AND library_id=? AND group_identity=?''',
          (server, library, identity)).fetchall()
        current, unknown = unique_episodes(rows)
        live = [r for r in rows if r['item_id'] and r['state'] not in {'removed', 'unindexed'}]
        parents = {str(integer(r['tmdb'], 1)) for r in live if r['kind'] == 'Series' and integer(r['tmdb'], 1)}
        ids = parents or {str(integer(r['tmdb'], 1)) for r in live if integer(r['tmdb'], 1)}
        tid = next(iter(ids)) if len(ids) == 1 and identity.startswith('series:') else ''
        cache = c.execute('SELECT * FROM history_episode_totals WHERE tmdb=?', (tid,)).fetchone() if tid else None
        total = cache['total'] if cache else None
        error = cache['error'] if cache else ''
        state = 'unidentified' if not tid else 'pending'
        if cache and (error or total is not None):
            state = 'error' if error else ('stale' if cache['next_at'] <= self.history.clock() else 'ready')
        return {'current': current, 'total': total, 'tmdb_id': tid, 'state': state,
                'checked_at': cache['checked_at'] if cache else 0, 'error': error,
                'numbering_unknown': unknown}

    def request(self, groups):
        now = self.history.clock()
        ids = {g['episode_progress']['tmdb_id'] for g in groups if g.get('episode_progress', {}).get('tmdb_id')}
        if ids:
            with self.history.db() as c:
                c.executemany('''INSERT INTO history_episode_totals(tmdb,requested_at,queued_at) VALUES (?,?,?)
                  ON CONFLICT(tmdb) DO UPDATE SET requested_at=excluded.requested_at
                  WHERE history_episode_totals.requested_at < excluded.requested_at-60''', [(tid, now, now) for tid in ids])

    def seed_catalog(self):
        """Discover series from the existing audit; never scan Emby or TMDB in the page request."""
        now = self.history.clock()
        server = self.history.get_meta('server', '')
        previous = self.history.get_meta('episode_totals_catalog', {})
        scope, scope_args = self.history.scope_sql()
        if not server or (previous.get('server') == server and previous.get('libraries') == scope_args and now - previous.get('at', 0) < CATALOG_INTERVAL):
            return 0
        with self.history.db() as c:
            rows = c.execute("SELECT DISTINCT tmdb FROM observations WHERE server=? AND "+scope+" AND kind='Series' AND item_id!='' AND state NOT IN ('removed','unindexed') AND tmdb!=''", [server]+scope_args).fetchall()
        ids = {str(integer(r['tmdb'], 1)) for r in rows if integer(r['tmdb'], 1)}
        with self.history.db() as c:
            c.executemany('''INSERT INTO history_episode_totals(tmdb,requested_at,queued_at,catalog_seen)
              VALUES (?,0,?,?) ON CONFLICT(tmdb) DO UPDATE SET catalog_seen=excluded.catalog_seen''',
              [(tid, now, now) for tid in ids])
        self.history.set_meta('episode_totals_catalog', {'server': server, 'at': now, 'series': len(ids), 'libraries': scope_args})
        return len(ids)

    def fetch(self, tid):
        config = self.history.client.config
        key = config.get('tmdb_api_key')
        if not key:
            return None, '未配置 TMDB API Key', 900
        proxy = config.get('proxy_url')
        try:
            response = requests.get('https://api.themoviedb.org/3/tv/' + tid,
                params={'api_key': key, 'language': 'zh-CN'}, timeout=(5, 12), allow_redirects=False,
                proxies={'http': proxy, 'https': proxy} if proxy else None)
            if response.status_code != 200:
                return None, 'TMDB HTTP ' + str(response.status_code), DAY if response.status_code == 404 else 900
            body = response.json()
            total = integer(body.get('number_of_episodes'))
            if str(body.get('id')) != tid or total is None:
                return None, 'TMDB 总集数无效', 900
            return total, '', DAY
        except (requests.RequestException, ValueError, TypeError, AttributeError):
            # Never put request URLs, credentials or proxy errors into the page/log.
            return None, 'TMDB 连接失败或响应无效', 900

    def process(self, tid):
        if self.history.stop_event.is_set() or self.history.clock() < self.history.get_meta('episode_totals_backoff', 0):
            return False
        total, error, interval = self.fetch(tid)
        now = self.history.clock()
        pause = {'未配置 TMDB API Key': 900, 'TMDB HTTP 401': 900, 'TMDB HTTP 403': 900,
                 'TMDB HTTP 429': 900, 'TMDB HTTP 503': 60, 'TMDB 连接失败或响应无效': 60}.get(error)
        if pause:
            self.history.set_meta('episode_totals_backoff', now + pause)
        # The network read never holds a database transaction. Failure retains last success.
        with self.history.db() as c:
            if error:
                c.execute('UPDATE history_episode_totals SET next_at=?,queued_at=?,error=? WHERE tmdb=?',
                          (now + interval, now + interval, error, tid))
            else:
                c.execute('UPDATE history_episode_totals SET total=?,checked_at=?,next_at=?,queued_at=?,error=? WHERE tmdb=?',
                          (total, now, now + interval, now + interval, '', tid))
        return True

    def step(self):
        now = self.history.clock()
        if self.history.stop_event.is_set() or now < self.history.get_meta('episode_totals_backoff', 0):
            return False
        scope, scope_args = self.history.scope_sql('o')
        eligible = """tmdb IN (SELECT o.tmdb FROM observations o WHERE o.server=? AND """+scope+"""
          AND o.kind='Series' AND o.item_id!='' AND o.state NOT IN ('removed','unindexed'))"""
        args = [self.history.get_meta('server','')]+scope_args
        with self.history.db() as c:
            # At most half the batch is priority work. Reserve the rest for the
            # oldest due entries so navigation/polling cannot starve the catalogue.
            visible = c.execute('''SELECT tmdb FROM history_episode_totals WHERE '''+eligible+''' AND next_at<=? AND requested_at>=?
              ORDER BY requested_at DESC,queued_at,tmdb LIMIT ?''', args+[now, now - 120, BATCH_SIZE // 2]).fetchall()
            oldest = c.execute('''SELECT tmdb FROM history_episode_totals WHERE '''+eligible+''' AND next_at<=?
              AND (catalog_seen>=? OR requested_at>=?) ORDER BY queued_at,tmdb LIMIT ?''',
              args+[now, now - CATALOG_INTERVAL * 2, now - DAY, BATCH_SIZE]).fetchall()
        ids = list(dict.fromkeys(r['tmdb'] for r in [*visible, *oldest]))[:BATCH_SIZE]
        if not ids:
            return False
        with ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix='history-tmdb') as pool:
            return any(list(pool.map(self.process, ids)))

    def run_forever(self):
        # Separate worker/lock: a slow TMDB response cannot delay Emby audit or repair jobs.
        with open(self.history.database + '.episodes.lock', 'a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return
            while not self.history.stop_event.wait(2):
                try:
                    self.seed_catalog()
                    self.step()
                except Exception:
                    log.warning('刮削记录总集数查询暂缓；保留已有缓存')
                    self.history.stop_event.wait(30)
