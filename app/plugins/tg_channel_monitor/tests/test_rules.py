import unittest
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from rules import decide, parse_seasons, parse_episodes, clean_title  # noqa: E402


def item(**kw):
    base = {'title': '测试', 'tmdb_id': '100', 'media_type': 'movie',
            'share_seasons': set(), 'share_episodes': set()}
    base.update(kw)
    return base


class DecisionTests(unittest.TestCase):
    def test_new_movie_enters_when_emby_missing(self):
        result = decide(item(tmdb_id='27062'), {}, [], {'movie_exists': False}, auto_new=True)
        self.assertEqual(result['decision'], 'match')
        self.assertEqual(result['match_kind'], 'new')

    def test_new_series_with_s01_enters(self):
        result = decide(item(tmdb_id='500', media_type='tv', share_seasons={1},
                             share_episodes={(1, 1), (1, 2)}),
                        {}, [], {'series_exists': False, 'episodes': set(), 'seasons': set()}, auto_new=True)
        self.assertEqual(result['decision'], 'match')
        self.assertEqual(result['match_kind'], 'new')
        self.assertEqual(result['seasons'], [1])

    def test_s02_without_library_s01_is_skipped_and_reasoned(self):
        result = decide(item(tmdb_id='501', media_type='tv', share_seasons={2},
                             share_episodes={(2, 1)}),
                        {}, [], {'series_exists': False, 'episodes': set(), 'seasons': set()}, auto_new=True)
        self.assertEqual(result['decision'], 'skip')
        self.assertEqual(result['reason_code'], 'missing_s01')
        self.assertIn('库内缺少 S01', result['reason'])

    def test_s02_allowed_when_library_has_s01(self):
        result = decide(item(tmdb_id='502', media_type='tv', share_seasons={2},
                             share_episodes={(2, 1)}),
                        {}, [], {'series_exists': True, 'episodes': {(1, 1)},
                                 'seasons': {1}}, auto_new=True)
        self.assertEqual(result['decision'], 'match')
        self.assertEqual(result['match_kind'], 'new')
        self.assertEqual(result['seasons'], [2])

    def test_gap_hit_has_precedence(self):
        gaps = {'600': {'series_name': '缺口剧', 'series_id': '9',
                        'gaps': [{'season': 2, 'episode': 3}]}}
        result = decide(item(tmdb_id='600', media_type='tv', share_seasons={2},
                             share_episodes={(2, 3)}), gaps, [], {'series_exists': True,
                             'episodes': {(1, 1), (2, 1), (2, 2)}, 'seasons': {1, 2}})
        self.assertEqual(result['match_kind'], 'gap')
        self.assertEqual(result['episodes'], [(2, 3)])

    def test_request_hit(self):
        requests = [{'tmdb_id': '700', 'media_type': 'movie', 'title': '求片电影', 'season': 0, 'episodes': ''}]
        result = decide(item(tmdb_id='700'), {}, requests, {'movie_exists': False})
        self.assertEqual(result['match_kind'], 'request')

    def test_emby_existing_skips(self):
        result = decide(item(tmdb_id='800'), {}, [], {'movie_exists': True})
        self.assertEqual(result['reason_code'], 'emby_exists')

    def test_parse_season_range_and_clean_title(self):
        self.assertEqual(parse_seasons('某某 S01-S03'), {1, 2, 3})
        self.assertEqual(parse_seasons('第二季'), {2})
        self.assertEqual(parse_episodes('S02E03'), {(2, 3)})
        self.assertEqual(clean_title('🎬 金关 (2026) 1'), '金关 (2026)')


if __name__ == '__main__':
    unittest.main()
