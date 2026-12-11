import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rules import (movie_quality_decision, quality_profile, resolve_dry_run,
                   season_complete, season_quality_decision, tv_tier)


class MovieWashTests(unittest.TestCase):
    def test_1080_library_adds_4k_dual(self):
        result = movie_quality_decision(
            ['Movie.2024.2160p.WEB-DL.H265.mkv'],
            ['Movie.2024.1080p.WEB-DL.H264.mkv'],
        )
        self.assertEqual('dual', result['decision'])
        self.assertEqual('dual', result['kind'])
        self.assertIn('4K 槽', result['reason'])

    def test_4k_library_adds_1080p_bluray_dual(self):
        for source in ('BluRay', 'Blu-ray', 'BDRip', 'REMUX'):
            with self.subTest(source=source):
                result = movie_quality_decision(
                    [f'Movie.2024.1080p.{source}.x264.mkv'],
                    ['Movie.2024.2160p.WEB-DL.H265.mkv'],
                )
                self.assertEqual('dual', result['decision'], source)
                self.assertIn('1080p 槽', result['reason'])

    def test_4k_library_rejects_plain_1080p_webdl(self):
        for source in ('WEB-DL', 'HDTV'):
            with self.subTest(source=source):
                result = movie_quality_decision(
                    [f'Movie.2024.1080p.{source}.x264.mkv'],
                    ['Movie.2024.2160p.WEB-DL.H265.mkv'],
                )
                self.assertEqual('skip', result['decision'])
                self.assertIn('不是 BluRay 来源', result['reason'])

    def test_same_resolution_remux_washes_normal(self):
        result = movie_quality_decision(
            ['Movie.2024.1080p.REMUX.AVC.mkv'],
            ['Movie.2024.1080p.BluRay.x264.mkv'],
        )
        self.assertEqual('wash', result['decision'])
        self.assertIn('REMUX 洗普通版', result['reason'])

    def test_effects_subtitle_washes_same_tier(self):
        result = movie_quality_decision(
            ['Movie.2024.1080p.BluRay.特效字幕.ASS.mkv'],
            ['Movie.2024.1080p.BluRay.x264.mkv'],
        )
        self.assertEqual('wash', result['decision'])
        self.assertIn('特效字幕', result['reason'])

    def test_effects_cannot_wash_existing_remux(self):
        result = movie_quality_decision(
            ['Movie.2024.1080p.WEB-DL.特效字幕.ASS.mkv'],
            ['Movie.2024.1080p.REMUX.AVC.mkv'],
        )
        self.assertEqual('skip', result['decision'])
        self.assertIn('永远不能洗已有 REMUX', result['reason'])

    def test_source_upgrade_washes(self):
        result = movie_quality_decision(
            ['Movie.2024.1080p.BluRay.x264.mkv'],
            ['Movie.2024.1080p.WEB-DL.x264.mkv'],
        )
        self.assertEqual('wash', result['decision'])
        self.assertIn('来源升级', result['reason'])

    def test_same_tier_does_not_wash(self):
        result = movie_quality_decision(
            ['Movie.2024.1080p.WEB-DL.x264.mkv'],
            ['Movie.2024.1080p.WEB-DL.x265.mkv'],
        )
        self.assertEqual('skip', result['decision'])
        self.assertIn('不洗版', result['reason'])

    def test_unknown_existing_source_does_not_wash(self):
        result = movie_quality_decision(
            ['Movie.2024.1080p.WEB-DL.x264.mkv'],
            ['Movie.2024.1080p.mkv'],
        )
        self.assertEqual('skip', result['decision'])
        self.assertIn('来源未知', result['reason'])


class SeasonWashTests(unittest.TestCase):
    def _season(self, episodes):
        return {(1, episode) for episode in episodes}

    def test_single_episode_never_washes(self):
        episodes = self._season([1])
        self.assertFalse(season_complete(episodes, 1, 10))
        result = season_quality_decision(
            ['Show.S01E01.2160p.REMUX.mkv'],
            ['Show.S01E01.1080p.WEB-DL.mkv'],
            season_complete(episodes, 1, 10), 10,
        )
        self.assertEqual('skip', result['decision'])
        self.assertIn('未覆盖整季', result['reason'])

    def test_partial_season_never_washes(self):
        episodes = self._season(range(1, 9))  # 8 of 10 episodes
        self.assertFalse(season_complete(episodes, 1, 10))
        result = season_quality_decision(
            [f'Show.S01E{e:02d}.2160p.REMUX.mkv' for e in range(1, 9)],
            [f'Show.S01E{e:02d}.1080p.BluRay.mkv' for e in range(1, 11)],
            False, 10,
        )
        self.assertEqual('skip', result['decision'])
        self.assertFalse(result['authoritative'])

    def test_whole_season_same_or_lower_does_not_wash(self):
        episodes = self._season(range(1, 11))
        self.assertTrue(season_complete(episodes, 1, 10))
        result = season_quality_decision(
            [f'Show.S01E{e:02d}.1080p.BluRay.mkv' for e in range(1, 11)],
            [f'Show.S01E{e:02d}.1080p.BluRay.mkv' for e in range(1, 11)],
            True, 10,
        )
        self.assertEqual('skip', result['decision'])
        self.assertIn('未严格高于', result['reason'])

    def test_whole_season_higher_washes(self):
        episodes = self._season(range(1, 11))
        result = season_quality_decision(
            [f'Show.S01E{e:02d}.2160p.REMUX.mkv' for e in range(1, 11)],
            [f'Show.S01E{e:02d}.1080p.BluRay.mkv' for e in range(1, 11)],
            True, 10,
        )
        self.assertEqual('wash', result['decision'])
        self.assertIn('4K REMUX', result['reason'])
        self.assertIn('1080p BluRay', result['reason'])


class QualityParseTests(unittest.TestCase):
    def test_profiles(self):
        self.assertEqual(2160, quality_profile('x.2160p.WEB-DL.mkv')['resolution'])
        self.assertEqual(2160, quality_profile('x.4K.BluRay.mkv')['resolution'])
        self.assertEqual('REMUX', quality_profile('x.1080p.REMUX.mkv')['source'])
        self.assertEqual('BluRay', quality_profile('x.1080p.BluRay.mkv')['source'])
        self.assertEqual('WEB-DL', quality_profile('x.1080p.WEB-DL.mkv')['source'])
        self.assertEqual('HDTV', quality_profile('x.1080p.HDTV.mkv')['source'])
        self.assertTrue(quality_profile('x.1080p.特效字幕.mkv')['effects'])
        self.assertTrue(quality_profile('x.1080p.WEB-DL.ASS.mkv')['effects'])
        self.assertFalse(quality_profile("Charlotte's Web 2006 1080p.mkv")['source'] == 'WEB-DL')

    def test_tv_tier_order(self):
        texts = [
            'x.720p.WEB-DL.mkv', 'x.1080p.WEB-DL.mkv', 'x.1080p.BluRay.mkv',
            'x.1080p.REMUX.mkv', 'x.2160p.WEB-DL.mkv', 'x.2160p.BluRay.mkv',
            'x.2160p.REMUX.mkv',
        ]
        tiers = [tv_tier(quality_profile(text)) for text in texts]
        self.assertEqual([1, 2, 3, 4, 5, 6, 7], tiers)


class DryRunGateTests(unittest.TestCase):
    def test_auto_ingest_off_forces_dry_run(self):
        for requested in (None, True, False, 'false', 'true'):
            with self.subTest(requested=requested):
                self.assertTrue(resolve_dry_run(False, requested))

    def test_auto_ingest_on_honors_request(self):
        self.assertFalse(resolve_dry_run(True, None))
        self.assertFalse(resolve_dry_run(True, False))
        self.assertTrue(resolve_dry_run(True, True))


if __name__ == '__main__':
    unittest.main(verbosity=2)
