from __future__ import annotations

import sqlite3
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from overlay.library_settings_patch import (
    HiddenLibrariesBody,
    _can_self_manage_libraries,
    api_get_user_libraries_fixed,
    api_update_hidden_libraries_fixed,
)

LIBRARIES = [
    {"Guid": "ga", "Name": "电影"},
    {"Guid": "gb", "Name": "剧集"},
    {"Guid": "gc", "Name": "音乐"},
]


class FakeResponse:
    def __init__(self, payload, status_code: int = 200):
        self._payload = payload
        self.status_code = status_code

    def json(self):
        return self._payload


class FakeMediaAPI:
    def __init__(self, libraries, policy):
        self.libraries = libraries
        self.policy = dict(policy)
        self.posts: list[dict] = []

    def get(self, path, timeout=None):
        if path == "/Library/VirtualFolders":
            return FakeResponse(self.libraries)
        if path.startswith("/Users/"):
            return FakeResponse({"Policy": dict(self.policy)})
        raise AssertionError(f"unexpected GET {path}")

    def post(self, path, json=None, timeout=None):
        self.posts.append({"path": path, "json": json})
        return FakeResponse({})


def make_request(user_id: str | None):
    session = {"req_user": {"Id": user_id}} if user_id else {}
    return SimpleNamespace(session=session)


class LibrarySettingsAllUsersTests(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="mh-lib-test-")
        self.db_path = str(Path(self.tmpdir) / "mediahub.db")
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "CREATE TABLE users_meta ("
                "user_id TEXT PRIMARY KEY, is_vip INTEGER DEFAULT 0, "
                "admin_enabled_folders TEXT, hidden_libraries TEXT DEFAULT '')"
            )
            conn.execute(
                "INSERT INTO users_meta (user_id, is_vip, admin_enabled_folders, hidden_libraries) "
                "VALUES ('u1', 0, 'ga,gb', '')"
            )
            conn.commit()
        self.api = FakeMediaAPI(
            LIBRARIES,
            {"EnableAllFolders": False, "EnabledFolders": ["ga", "gb"], "IsAdministrator": False},
        )
        self.stack = ExitStack()
        self.stack.enter_context(
            patch(
                "app.core.database.get_db_connection",
                side_effect=lambda *a, **k: sqlite3.connect(self.db_path),
            )
        )
        self.stack.enter_context(patch("app.core.database.SYSTEM_DB_PATH", self.db_path))
        self.stack.enter_context(patch("app.routers.users.media_api", self.api))
        self.stack.enter_context(
            patch("app.routers.users.invalidate_emby_users_cache", lambda: None)
        )

    def tearDown(self):
        self.stack.close()

    def hidden_in_db(self) -> str:
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                "SELECT hidden_libraries FROM users_meta WHERE user_id='u1'"
            ).fetchone()
        return (row[0] if row else "") or ""

    def test_every_signed_in_user_can_self_manage(self):
        self.assertTrue(_can_self_manage_libraries(False, {"IsAdministrator": False}))
        self.assertTrue(_can_self_manage_libraries(True, {}))

    def test_ordinary_user_hides_granted_library(self):
        result = api_update_hidden_libraries_fixed(
            make_request("u1"), HiddenLibrariesBody(hidden_libraries=["ga"])
        )
        self.assertEqual(result["status"], "success")
        self.assertEqual(self.hidden_in_db(), "ga")
        self.assertEqual(len(self.api.posts), 1)
        posted = self.api.posts[0]["json"]
        self.assertFalse(posted["EnableAllFolders"])
        self.assertEqual(posted["EnabledFolders"], ["gb"])

        status = api_get_user_libraries_fixed(make_request("u1"))
        self.assertTrue(status["can_modify_libraries"])
        by_id = {item["id"]: item for item in status["data"]}
        self.assertTrue(by_id["ga"]["hidden"])
        self.assertFalse(by_id["gb"]["hidden"])
        self.assertNotIn("gc", by_id)

    def test_ordinary_user_restores_granted_library(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("UPDATE users_meta SET hidden_libraries='ga' WHERE user_id='u1'")
            conn.commit()
        result = api_update_hidden_libraries_fixed(
            make_request("u1"), HiddenLibrariesBody(hidden_libraries=[])
        )
        self.assertEqual(result["status"], "success")
        self.assertEqual(self.hidden_in_db(), "")
        posted = self.api.posts[0]["json"]
        self.assertFalse(posted["EnableAllFolders"])
        self.assertEqual(posted["EnabledFolders"], ["ga", "gb"])
        status = api_get_user_libraries_fixed(make_request("u1"))
        self.assertEqual([item["hidden"] for item in status["data"]], [False, False])

    def test_ordinary_user_out_of_scope_guid_is_rejected(self):
        result = api_update_hidden_libraries_fixed(
            make_request("u1"), HiddenLibrariesBody(hidden_libraries=["gc"])
        )
        self.assertEqual(result["status"], "error")
        self.assertIn("无权", result["message"])
        self.assertIn("音乐", result["message"])
        self.assertTrue(result["can_modify_libraries"])
        self.assertEqual(self.hidden_in_db(), "")
        self.assertEqual(self.api.posts, [])

    def test_ordinary_user_never_gets_unrestricted(self):
        self.api.policy = {
            "EnableAllFolders": True,
            "EnabledFolders": [],
            "IsAdministrator": False,
        }
        result = api_update_hidden_libraries_fixed(
            make_request("u1"), HiddenLibrariesBody(hidden_libraries=[])
        )
        self.assertEqual(result["status"], "success")
        self.assertFalse(result["vip_self_service"])
        posted = self.api.posts[0]["json"]
        self.assertFalse(posted["EnableAllFolders"])
        self.assertEqual(posted["EnabledFolders"], ["ga", "gb", "gc"])

    def test_vip_keeps_unrestricted_behavior(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("UPDATE users_meta SET is_vip=1 WHERE user_id='u1'")
            conn.commit()
        result = api_update_hidden_libraries_fixed(
            make_request("u1"), HiddenLibrariesBody(hidden_libraries=[])
        )
        self.assertEqual(result["status"], "success")
        self.assertTrue(result["vip_self_service"])
        self.assertTrue(self.api.posts[0]["json"]["EnableAllFolders"])
        status = api_get_user_libraries_fixed(make_request("u1"))
        self.assertEqual(len(status["data"]), 3)

    def test_admin_keeps_unrestricted_behavior(self):
        self.api.policy = {
            "EnableAllFolders": False,
            "EnabledFolders": [],
            "IsAdministrator": True,
        }
        result = api_update_hidden_libraries_fixed(
            make_request("u1"), HiddenLibrariesBody(hidden_libraries=["gc"])
        )
        self.assertEqual(result["status"], "success")
        self.assertTrue(result["administrator_self_service"])
        self.assertEqual(self.hidden_in_db(), "gc")

    def test_unauthenticated_requests_are_rejected(self):
        status = api_get_user_libraries_fixed(make_request(None))
        self.assertEqual(status["status"], "error")
        self.assertIn("登录", status["message"])
        result = api_update_hidden_libraries_fixed(
            make_request(None), HiddenLibrariesBody(hidden_libraries=["ga"])
        )
        self.assertEqual(result["status"], "error")
        self.assertEqual(self.api.posts, [])
        self.assertEqual(self.hidden_in_db(), "")


if __name__ == "__main__":
    unittest.main(verbosity=2)
