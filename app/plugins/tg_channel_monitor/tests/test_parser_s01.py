"""Offline tests for the S01 inference and TMDB retry rules."""
from __future__ import annotations

import os
import sys
import unittest
from unittest import mock

import requests

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from tg_channel_monitor import monitor  # noqa: E402
from tg_channel_monitor.rules import NEW_TV_WHOLE_SEASON_REASON, decide, new_tv_whole_season_gate  # noqa: E402


def media(count=1, numbers=None, tmdb_count=None, title='剧集'):
    return {
        'media_type': 'tv', 'tmdb_id': '1', 'title': title,
        'regular_season_numbers': [1] * count if numbers is None else numbers,
        'season_count': count if numbers is None else len(numbers),
        'tmdb_number_of_seasons': count if tmdb_count is None else tmdb_count,
    }


def files(names, folder=''):
    return [{'name': name, 'path': (folder + '/' if folder else '') + name} for name in names]


def items(**kw):
    base = {'title': '剧集', 'tmdb_id': '1', 'media_type': 'tv',
            'share_seasons': set(), 'share_episodes': set()}
    base.update(kw)
    return base


class SingleSeasonInferenceTests(unittest.TestCase):
    def test_chuhan_infers_s01_and_all_episodes(self):
        rows = files([f'HDJ.E{i:02d}.ts' for i in range(1, 81)],
                     '楚汉传奇[2012][全80集][国粤双语][TVB高清翡翠台][1080i][245.51GB]')
        plan = monitor.infer_single_season('楚汉传奇 (2012)', media(title='楚汉传奇'), rows)
        self.assertTrue(plan['applied'])
        self.assertEqual(plan['episodes'], list(range(1, 81)))

    def test_bixuejian_infers_from_ep_prefix(self):
        rows = files([f'[碧血剑].2007.DY.WEB-DL.EP{i:02d}.1080p.AVC-OPS.mp4' for i in range(1, 31)],
                     '[碧血剑.全30集].2007.DY.WEB-DL.1080p.AVC.AAC-OPS')
        plan = monitor.infer_single_season('碧血剑 (2007)', media(title='碧血剑'), rows)
        self.assertTrue(plan['applied'])
        self.assertEqual(len(plan['episodes']), 30)
        self.assertEqual(plan['episodes'][0], 1)

    def test_huowang_infers_from_bracket_numbers(self):
        rows = files([
            '[GM-Team][国漫][火旺][Huo Wang][2026][01][HEVC][GB][4K].mp4',
            '[GM-Team][国漫][火旺][Huo Wang][2026][02][HEVC][GB][4K].mp4',
            '[GM-Team][国漫][火旺][Huo Wang][2026][03][HEVC][GB][4K].mp4',
        ], '[GM-Team][国漫][火旺][Huo Wang][2026][01-03][HEVC][GB][4K]')
        plan = monitor.infer_single_season('火旺 (2026)', media(title='火旺'), rows)
        self.assertTrue(plan['applied'])
        self.assertEqual(plan['episodes'], [1, 2, 3])

    def test_episode_range_expands(self):
        plan = monitor.infer_single_season('剧集', media(), files(['Show.E01-E08.1080p.mkv']))
        self.assertTrue(plan['applied'])
        self.assertEqual(plan['episodes'], list(range(1, 9)))

    def test_cn_episode_marker(self):
        plan = monitor.infer_single_season('剧集', media(), files(['剧集.第01集.mkv', '剧集.第02集.mkv']))
        self.assertTrue(plan['applied'])
        self.assertEqual(plan['episodes'], [1, 2])

    def test_pure_episode_filename(self):
        plan = monitor.infer_single_season('剧集', media(), files(['01.mkv', '02.mkv']))
        self.assertTrue(plan['applied'])
        self.assertEqual(plan['episodes'], [1, 2])

    def test_extras_are_filtered(self):
        rows = files(['Show.E01.mkv', 'Show.sample.mkv', 'Show.trailer.mkv',
                      'Show.花絮.mkv', 'Show.ED.mkv', 'Show.特典.mkv'])
        plan = monitor.infer_single_season('剧集', media(), rows)
        self.assertTrue(plan['applied'])
        self.assertEqual(plan['episodes'], [1])

    def test_no_episode_number_still_skips(self):
        plan = monitor.infer_single_season('剧集', media(), files(['movie.mkv']))
        self.assertTrue(plan['attempted'])
        self.assertFalse(plan['applied'])
        self.assertIn('未提取到集号', plan['reason'])


class StrictSkipTests(unittest.TestCase):
    def test_multi_season_never_infers(self):
        rows = files([f'Black.Clover.EP{i:02d}.mkv' for i in range(1, 5)])
        plan = monitor.infer_single_season('黑色五叶草 (2017)',
                                          media(count=2, numbers=[1, 2], title='黑色五叶草'), rows)
        self.assertFalse(plan['attempted'])
        self.assertFalse(plan['applied'])
        self.assertIn('季数', plan['reason'])

    def test_empty_season_list_never_infers(self):
        plan = monitor.infer_single_season('剧集', media(count=0, numbers=[], tmdb_count=0),
                                           files(['Show.E01.mkv']))
        self.assertFalse(plan['applied'])

    def test_explicit_title_season_blocks_inference(self):
        plan = monitor.infer_single_season('剧集 第2季', media(), files(['Show.E01.mkv']))
        self.assertFalse(plan['applied'])
        self.assertIn('标题', plan['reason'])

    def test_explicit_path_season_blocks_inference(self):
        plan = monitor.infer_single_season('剧集', media(),
                                          files(['Show.E01.mkv'], 'Show Season 2'))
        self.assertFalse(plan['applied'])
        self.assertIn('文件名', plan['reason'])

    def test_bdmv_package_skips(self):
        rows = files(['BDMV/STREAM/00001.m2ts', 'BDMV/STREAM/00002.m2ts'])
        plan = monitor.infer_single_season('剧集', media(), rows)
        self.assertFalse(plan['applied'])
        self.assertIn('BDMV', plan['reason'])

    def test_iso_package_skips(self):
        plan = monitor.infer_single_season('剧集', media(), files(['movie.iso']))
        self.assertFalse(plan['applied'])
        self.assertIn('BDMV/ISO', plan['reason'])

    def test_decide_still_rejects_seasonless_multi_season(self):
        result = decide(items(share_seasons=set(), share_episodes=set()), {}, [],
                        {'series_exists': True, 'episodes': set(), 'seasons': {1, 2}}, auto_new=True)
        self.assertEqual(result['decision'], 'skip')
        self.assertEqual(result['reason_code'], 'parse_failed')
        self.assertIn('未解析出季号', result['reason'])

    def test_decide_accepts_inferred_s01(self):
        result = decide(items(share_seasons={1}, share_episodes={(1, 1), (1, 2)}), {}, [],
                        {'series_exists': False, 'episodes': set(), 'seasons': set()}, auto_new=True)
        self.assertEqual(result['decision'], 'match')
        self.assertEqual(result['seasons'], [1])


class TmdbRetryTests(unittest.TestCase):
    class Response:
        def __init__(self, payload, status=200):
            self._payload = payload
            self.status_code = status

        def raise_for_status(self):
            if self.status_code >= 400:
                error = requests.HTTPError(str(self.status_code))
                error.response = self
                raise error

        def json(self):
            return self._payload

    def test_transient_runtime_error_recovers(self):
        calls = []

        def fake_get(url, **kwargs):
            calls.append(url)
            if len(calls) < 3:
                raise RuntimeError('temporary')
            return self.Response({'id': 41146, 'name': '楚汉传奇'})

        with mock.patch.object(monitor.requests, 'get', side_effect=fake_get), \
                mock.patch.object(monitor.time, 'sleep') as slept:
            data = monitor.TmdbAdapter('key')._get('https://api.themoviedb.org/3/tv/41146')
        self.assertEqual(data['id'], 41146)
        self.assertEqual(len(calls), 3)
        self.assertEqual([call.args[0] for call in slept.call_args_list], [0.5, 1.5])

    def test_timeout_recovers(self):
        calls = []

        def fake_get(url, **kwargs):
            calls.append(url)
            if len(calls) == 1:
                raise requests.Timeout('slow')
            return self.Response({'id': 1})

        with mock.patch.object(monitor.requests, 'get', side_effect=fake_get), \
                mock.patch.object(monitor.time, 'sleep'):
            self.assertEqual(monitor.TmdbAdapter('key')._get('https://x')['id'], 1)
        self.assertEqual(len(calls), 2)

    def test_exhausted_retries_keep_final_type(self):
        with mock.patch.object(monitor.requests, 'get', side_effect=RuntimeError('boom')), \
                mock.patch.object(monitor.time, 'sleep'):
            with self.assertRaises(RuntimeError):
                monitor.TmdbAdapter('key')._get('https://x')

    def test_not_found_is_not_retried(self):
        calls = []

        def fake_get(url, **kwargs):
            calls.append(url)
            return self.Response({'success': False}, status=404)

        with mock.patch.object(monitor.requests, 'get', side_effect=fake_get), \
                mock.patch.object(monitor.time, 'sleep'):
            with self.assertRaises(requests.HTTPError):
                monitor.TmdbAdapter('key')._get('https://x')
        self.assertEqual(len(calls), 1)

    def test_media_info_reports_regular_seasons(self):
        adapter = monitor.TmdbAdapter('key')
        payload = {'id': 73223, 'name': '黑色五叶草', 'number_of_seasons': 2,
                   'seasons': [{'season_number': 0}, {'season_number': 1}, {'season_number': 2}]}
        with mock.patch.object(adapter, '_get', return_value=payload):
            import asyncio
            info = asyncio.run(adapter.media_info('tv', 73223))
        self.assertEqual(info['regular_season_numbers'], [1, 2])
        self.assertEqual(info['season_count'], 2)
        self.assertEqual(info['tmdb_number_of_seasons'], 2)


class NewTvWholeSeasonGateTests(unittest.TestCase):
    def _decide(self, episodes, *, seasons=None, files=None, emby=None, gaps=None, requests=None):
        share_seasons = {s for s, _ in episodes} if seasons is None else seasons
        item = items(share_seasons=share_seasons, share_episodes=episodes, share_files=files)
        state = emby or {'series_exists': False, 'episodes': set(), 'seasons': set(), 'item': None}
        return decide(item, gaps or {}, requests or [], state, auto_new=True)

    def test_new_tv_single_e16_skips(self):
        result = self._decide({(1, 16)}, files=1)
        self.assertEqual(result['decision'], 'skip')
        self.assertEqual(result['reason_code'], 'new_tv_single_episode')
        self.assertEqual(result['reason'], NEW_TV_WHOLE_SEASON_REASON)

    def test_new_tv_single_e21_skips(self):
        result = self._decide({(1, 21)}, files=1)
        self.assertEqual(result['decision'], 'skip')
        self.assertEqual(result['reason_code'], 'new_tv_single_episode')

    def test_new_tv_whole_s01_matches(self):
        result = self._decide({(1, e) for e in range(1, 11)}, files=10)
        self.assertEqual(result['decision'], 'match')
        self.assertEqual(result['match_kind'], 'new')
        self.assertEqual(result['seasons'], [1])
        self.assertEqual(len(result['episodes']), 10)

    def test_new_tv_multi_episode_without_e01_skips(self):
        result = self._decide({(1, e) for e in range(2, 11)}, files=9)
        self.assertEqual(result['decision'], 'skip')
        self.assertEqual(result['reason_code'], 'new_tv_not_from_e01')
        self.assertEqual(result['reason'], NEW_TV_WHOLE_SEASON_REASON)

    def test_new_tv_single_file_season_pack_skips(self):
        result = self._decide({(1, e) for e in range(1, 11)}, files=1)
        self.assertEqual(result['decision'], 'skip')
        self.assertEqual(result['reason_code'], 'new_tv_single_episode')

    def test_existing_library_single_episode_gap_matches(self):
        gaps = {'1': {'series_id': '2129907', 'series_name': '多喜一家人',
                      'gaps': [{'season': 1, 'episode': 34}]}}
        emby = {'series_exists': True, 'item': {'Id': '2129907', 'Name': '多喜一家人'},
                'episodes': {(1, e) for e in range(1, 34)}, 'seasons': {1}}
        result = self._decide({(1, 34)}, files=1, emby=emby, gaps=gaps)
        self.assertEqual(result['decision'], 'match')
        self.assertEqual(result['match_kind'], 'gap')
        self.assertEqual(result['series_id'], '2129907')

    def test_existing_library_single_episode_request_matches(self):
        requests = [{'tmdb_id': '1', 'media_type': 'tv', 'title': '疾风劲草',
                     'season': 1, 'episodes': '', 'status': 0}]
        emby = {'series_exists': True, 'item': {'Id': '2148975', 'Name': '疾风劲草'},
                'episodes': {(1, e) for e in range(1, 8)}, 'seasons': {1}}
        result = self._decide({(1, 8)}, files=1, emby=emby, requests=requests)
        self.assertEqual(result['decision'], 'match')
        self.assertEqual(result['match_kind'], 'request')

    def test_inferred_s01_still_matches(self):
        result = self._decide({(1, 1), (1, 2), (1, 3)}, files=3)
        self.assertEqual(result['decision'], 'match')
        self.assertEqual(result['seasons'], [1])

    def test_gate_helper_rejects_empty_episode_list(self):
        allowed, code = new_tv_whole_season_gate({1}, set(), 3)
        self.assertFalse(allowed)
        self.assertEqual(code, 'new_tv_not_from_e01')

    def test_gate_helper_accepts_whole_season(self):
        allowed, code = new_tv_whole_season_gate({1}, {(1, 1), (1, 2)}, 2)
        self.assertTrue(allowed)
        self.assertEqual(code, '')


if __name__ == '__main__':
    unittest.main(verbosity=2)
