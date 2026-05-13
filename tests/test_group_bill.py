"""
Unit tests for the 「群組帳單」 feature.

Run with: pytest tests/test_group_bill.py -v
"""
import sys
import os
from unittest.mock import MagicMock, patch

if "psycopg2" not in sys.modules:
    sys.modules["psycopg2"] = MagicMock()
os.environ.setdefault("CHANNEL_SECRET", "test_secret")
os.environ.setdefault("CHANNEL_ACCESS_TOKEN", "test_token")
os.environ.setdefault("ADMIN_ID", "admin_user_id")
os.environ.setdefault("DATABASE_URL", "postgresql://localhost/test")

project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

import main as app
from tests.conftest import FakeCursor, make_event


class TestGroupBillFeature:

    def _call_handle(self, event, cur, yearly_members=None, name_map=None):
        if yearly_members is None:
            yearly_members = set()
        if name_map is None:
            name_map = {}

        def fake_is_yearly(uid, gid):
            return uid in yearly_members

        def fake_fetch_name(uid, gid):
            return name_map.get(uid)

        def fake_should_fetch(uid, gid):
            return False

        mock_api = MagicMock()
        mock_api.reply_message = MagicMock()
        mock_api.get_profile = MagicMock()

        with patch("main.line_bot_api", mock_api), \
             patch.object(app, "get_cursor", return_value=cur), \
             patch.object(app, "is_yearly_member", side_effect=fake_is_yearly), \
             patch.object(app, "fetch_group_member_name", side_effect=fake_fetch_name), \
             patch.object(app, "should_fetch_profile", side_effect=fake_should_fetch):
            mock_api.get_profile.side_effect = lambda uid: MagicMock(
                display_name=name_map.get(uid, "Mock"))
            app.handle_message(event)

        return mock_api.reply_message

    def _make_event(self, text="test", user_id="test_user",
                   source_type="group", group_id="test_group"):
        return make_event(text, user_id, source_type, group_id)

    def _get_reply_text(self, mock):
        assert mock.called, "reply_message was not called"
        _, msg = mock.call_args[0]
        return msg.text

    def test_no_debt_returns_empty_message(self):
        cur = FakeCursor()
        cur.add_fetchall("FROM users u", [])
        cur.add_fetchone("key='price'", None)

        reply_mock = self._call_handle(self._make_event(), cur)
        text = self._get_reply_text(reply_mock)
        assert text == "✅ 目前無欠款", f"Got: {text!r}"

    def test_single_user_debt(self):
        cur = FakeCursor()
        cur.add_fetchall("FROM users u", [("uid1", "Alice", 3)])
        cur.add_fetchone("key='price'", ("60",))

        reply_mock = self._call_handle(
            self._make_event(), cur, name_map={"uid1": "Alice"})
        text = self._get_reply_text(reply_mock)
        assert "Alice" in text
        assert "3次 / 180元" in text

    def test_multiple_users_sorted_by_count_desc(self):
        cur = FakeCursor()
        cur.add_fetchall("FROM users u", [
            ("uid1", "Bobby",     1),
            ("uid2", "Catherine", 5),
            ("uid3", "Andrew",    2),
        ])
        cur.add_fetchone("key='price'", ("50",))

        reply_mock = self._call_handle(
            self._make_event(), cur,
            name_map={"uid1": "Bobby", "uid2": "Catherine", "uid3": "Andrew"})
        text = self._get_reply_text(reply_mock)
        lines = text.split("\n")
        cathy_pos = next(i for i, l in enumerate(lines) if "Catherine" in l)
        bob_pos   = next(i for i, l in enumerate(lines) if "Bobby"     in l)
        assert cathy_pos < bob_pos, "5次 should appear before 1次"

    def test_yearly_member_excluded(self):
        cur = FakeCursor()
        cur.add_fetchall("FROM users u", [
            ("uid1", "AliceY", 3),
            ("uid2", "Bobby",  1),
        ])
        cur.add_fetchone("key='price'", ("60",))

        reply_mock = self._call_handle(
            self._make_event(), cur,
            yearly_members={"uid1"},
            name_map={"uid1": "AliceY", "uid2": "Bobby"})
        text = self._get_reply_text(reply_mock)
        assert "AliceY" not in text, "Yearly member should be excluded"
        assert "Bobby" in text

    def test_private_chat_works(self):
        cur = FakeCursor()
        cur.add_fetchall("FROM users u", [("uid456", "MyName", 2)])
        cur.add_fetchone("key='price'", ("60",))

        reply_mock = self._call_handle(
            self._make_event(source_type="user", user_id="uid456"), cur,
            name_map={"uid456": "MyName"})
        text = self._get_reply_text(reply_mock)
        assert "MyName" in text
        assert "2次 / 120元" in text

    def test_short_name_no_at_prefix(self):
        cur = FakeCursor()
        cur.add_fetchall("FROM users u", [("uid1", "阿明", 1)])
        cur.add_fetchone("key='price'", ("50",))

        reply_mock = self._call_handle(
            self._make_event(), cur, name_map={"uid1": "阿明"})
        text = self._get_reply_text(reply_mock)
        assert "阿明" in text and "@阿明" not in text
        assert "1次 / 50元" in text

    def test_long_name_with_at_prefix(self):
        cur = FakeCursor()
        cur.add_fetchall("FROM users u", [("uid1", "王小明", 2)])
        cur.add_fetchone("key='price'", ("50",))

        reply_mock = self._call_handle(
            self._make_event(), cur, name_map={"uid1": "王小明"})
        text = self._get_reply_text(reply_mock)
        assert "@王小明" in text
        assert "2次 / 100元" in text

    def test_no_db_connection_returns_error(self):
        mock_api = MagicMock()
        mock_api.reply_message = MagicMock()
        with patch("main.line_bot_api", mock_api), \
             patch.object(app, "get_cursor", return_value=None):
            app.handle_message(self._make_event())

        text = self._get_reply_text(mock_api.reply_message)
        assert "❌ 資料庫連線失敗" in text


if __name__ == "__main__":
    import pytest
    pytest.main([__file__, "-v"])