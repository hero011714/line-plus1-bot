"""測試設定：使用真正的 PostgreSQL 測試帳務 SQL。

本機執行方式（需要 PostgreSQL）：
    TEST_DATABASE_URL=postgresql://postgres@localhost:5432/postgres?sslmode=disable pytest

每次測試前會清空所有資料表；沒有設定 TEST_DATABASE_URL 時整個測試會跳過。
"""
from __future__ import annotations

import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL", "")

os.environ["CHANNEL_SECRET"] = "test_secret"
os.environ["CHANNEL_ACCESS_TOKEN"] = "test_token"
os.environ["ADMIN_ID"] = "U_SUPER"
os.environ["DATABASE_URL"] = TEST_DATABASE_URL

project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

import main

GROUP = "G_TEST"
TABLES = ("users", "config", "signups", "events", "yearly_members", "group_admins")


def pytest_collection_modifyitems(config, items):
    if not TEST_DATABASE_URL:
        skip = pytest.mark.skip(reason="TEST_DATABASE_URL 未設定")
        for item in items:
            item.add_marker(skip)


@pytest.fixture
def db():
    """乾淨的資料庫：刪掉所有資料表後重新初始化。"""
    main._last_db_failure = 0.0
    main._schema_ready = False
    with main.db_cursor() as cur:
        for table in TABLES:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
    assert main.init_tables()
    yield main


class FakeLine:
    """取代 LINE API，記錄機器人回覆的內容。"""

    def __init__(self, names: dict[str, str] | None = None):
        self.names = names or {}
        self.replies: list[str] = []
        self.api = MagicMock()
        self.api.reply_message.side_effect = lambda token, msg: self.replies.append(msg.text)
        self.api.get_group_member_profile.side_effect = self._profile
        self.api.get_profile.side_effect = lambda uid: self._profile(None, uid)
        self.api.get_bot_info.return_value = SimpleNamespace(user_id="U_BOT")
        self.api.get_group_summary.side_effect = lambda gid: SimpleNamespace(group_name=f"群組{gid}")

    def _profile(self, _gid, uid):
        if uid not in self.names:
            raise RuntimeError("profile not found")
        return SimpleNamespace(display_name=self.names[uid])

    @property
    def last(self) -> str:
        return self.replies[-1]


@pytest.fixture
def line(monkeypatch):
    fake = FakeLine({
        "U_SUPER": "社長Willie",
        "U_A": "Alice",
        "U_B": "Bobby",
        "U_C": "Carol",
    })
    monkeypatch.setattr(main, "line_bot_api", fake.api)
    monkeypatch.setattr(main, "_bot_user_id", "U_BOT")
    return fake


def make_event(text: str, user_id: str, group_id: str = GROUP, mentions: list[str] | None = None,
               names: dict[str, str] | None = None):
    """建立 LINE 文字訊息事件。mentions 依序附加在文字後面：'已繳' + ' @Alice'。"""
    names = names or {}
    mentionees = []
    full = text
    for uid in mentions or []:
        label = "@" + names.get(uid, uid)
        # 「@人 +N」格式：提及放在最前面
        if text.startswith(("+", "-")):
            mentionees.append(SimpleNamespace(user_id=uid, index=0, length=len(label)))
            full = label + " " + full
        else:
            full += " "
            mentionees.append(SimpleNamespace(user_id=uid, index=len(full), length=len(label)))
            full += label
    message = SimpleNamespace(
        text=full,
        mention=SimpleNamespace(mentionees=mentionees) if mentionees else None,
    )
    source = SimpleNamespace(type="group", group_id=group_id, user_id=user_id)
    return SimpleNamespace(source=source, message=message, reply_token="token")


@pytest.fixture
def say(db, line):
    """模擬群組裡有人傳訊息，回傳機器人的回覆。"""
    def _say(user_id: str, text: str, mentions: list[str] | None = None,
             group_id: str = GROUP) -> str:
        before = len(line.replies)
        main.handle_message(make_event(text, user_id, group_id, mentions, line.names))
        return line.replies[-1] if len(line.replies) > before else ""
    return _say
