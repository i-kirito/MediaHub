from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import patch


class _FakeStore:
    def __init__(self):
        self.calls = []

    def create(self, **kwargs):
        self.calls.append(kwargs)
        return "job-12345678"


class _FakePlugin:
    def __init__(self, enabled=True, cookie="__pus=x; __puus=y"):
        self.enabled = enabled
        self._cookie_value = cookie
        self.store = _FakeStore()

    def _cookie(self):
        return self._cookie_value


class _FakeEmby:
    def __init__(self, *args, **kwargs):
        pass

    def libraries(self):
        return [{"Name": "动画电影"}]

    def season_version_texts(self, series_id, season):
        return [f"Show - S01E0{ep} - 1080p.WEB-DL.mkv" for ep in (1, 2)]


class GapQuarkImportTests(unittest.TestCase):
    def test_gaps_movie_enqueues_existing_quark115_queue(self):
        from overlay import gap_quark_import as gqi

        plugin = _FakePlugin()
        payload = SimpleNamespace(
            type="movie", series_id="", tmdb_id=13398,
            result={"title": "东京教父 (2003)", "search_tmdb_id": 13398,
                    "video_resolution": ["4K"], "source": ["WEB-DL/WEBRip"], "remark": "4K"},
            series_name="东京教父", targets=[], season=0, episodes=[],
        )
        files = [{"fid": "a" * 32, "name": "Tokyo.Godfathers.2160p.mkv",
                  "size": 100, "season": 0, "episode": 0}]
        with patch.object(gqi, "require_available", return_value=plugin), \
             patch.object(gqi, "_collect_files", return_value=files), \
             patch.object(gqi, "emby_item", return_value={}), \
             patch.object(gqi, "tmdb_movie", return_value={
                 "title": "东京教父", "year": "2003", "original_language": "ja", "genres": ["动画"]}), \
             patch("app.plugins.tg_channel_monitor.monitor.Emby", _FakeEmby):
            info = gqi.enqueue_gap(payload, {"share_url": "https://pan.quark.cn/s/abc", "access_code": "x"})
        self.assertEqual(info["job_id"], "job-12345678")
        self.assertEqual(info["mode"], "new")
        call = plugin.store.calls[0]
        self.assertEqual(call["payload"]["kind"], "movie")
        self.assertEqual(call["payload"]["tmdb_id"], 13398)
        self.assertEqual(call["items"][0]["dst"], "Tokyo.Godfathers.2160p.mkv")

    def test_refine_tv_wash_enqueues_without_not_115_error(self):
        from overlay import gap_quark_import as gqi

        plugin = _FakePlugin()
        review = {
            "id": 1003, "item_id": "1782381",
            "current_quality": {"representative_episode": {"season": 1}},
            "search_result": {"title": "Show (2026)", "video_resolution": ["4K"],
                              "source": ["WEB-DL/WEBRip"], "remark": "[4K] S01全"},
        }
        item = {"Id": "1782381", "Type": "Series", "Name": "Show",
                "Path": "/media/115/115影视/动漫/日本番剧/Show (2026) {tmdbid=302051}",
                "ProviderIds": {"Tmdb": "302051"}}
        files = [
            {"fid": "b" * 32, "name": "Show.S01E01.2160p.mkv", "size": 10,
             "season": 1, "episode": 1},
            {"fid": "c" * 32, "name": "Show.S01E02.2160p.mkv", "size": 10,
             "season": 1, "episode": 2},
        ]
        with patch.object(gqi, "require_available", return_value=plugin), \
             patch.object(gqi, "_collect_files", return_value=files), \
             patch.object(gqi, "emby_item", return_value=item), \
             patch("app.plugins.tg_channel_monitor.monitor.Emby", _FakeEmby), \
             patch.object(gqi, "tmdb_season_episode_count", return_value=2), \
             patch("app.plugins.quark115.ingest.series_info", return_value={
                 "id": "1782381", "name": "Show", "path": item["Path"], "tmdb": "302051"}):
            info = gqi.enqueue_review(review, {"share_url": "https://pan.quark.cn/s/abc"})
        self.assertEqual(info["mode"], "wash")
        call = plugin.store.calls[0]
        self.assertEqual(call["payload"]["kind"], "tv_wash")
        self.assertEqual(call["payload"]["review_id"], 1003)
        self.assertEqual(len(call["items"]), 2)

    def test_non_115_non_quark_is_still_rejected(self):
        from overlay.refiner_engine.routers import subscribe as sub

        self.assertEqual(
            sub._quark_unlock_data(
                {"status": "not_115", "data": {"share_url": "https://pan.baidu.com/s/1abc"}}
            ),
            {},
        )
        self.assertEqual(
            sub._quark_unlock_data({"status": "transferred", "data": {}}),
            {},
        )
        quark = sub._quark_unlock_data(
            {"status": "not_115", "data": {"share_url": "https://pan.quark.cn/s/1234abcd"}}
        )
        self.assertEqual(quark["share_url"], "https://pan.quark.cn/s/1234abcd")

    def test_disabled_or_logged_out_quark115_is_explicit(self):
        from overlay import gap_quark_import as gqi

        with patch.object(gqi, "_plugin_enabled", return_value=False):
            with self.assertRaisesRegex(gqi.QuarkUnavailable, "未启用"):
                gqi.require_available(_FakePlugin(enabled=False, cookie=""))
        with patch.object(gqi, "_plugin_enabled", return_value=True):
            with self.assertRaisesRegex(gqi.QuarkUnavailable, "未登录"):
                gqi.require_available(_FakePlugin(enabled=False, cookie=""))


if __name__ == "__main__":
    unittest.main()
