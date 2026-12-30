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
REGULARS = ("U_SUPER", "U_A", "U_B", "U_C", "U_D", "U_E")


def mark_regulars(user_ids, *groups):
    with main.db_cursor() as cur:
        for gid in groups:
            for uid in user_ids:
                cur.execute(
                    "INSERT INTO users (user_id, group_id, trial_state) VALUES (%s, %s, 'used') "
                    "ON CONFLICT (user_id, group_id) DO UPDATE SET trial_state = 'used'",
                    (uid, gid),
                )
TABLES = ("users", "config", "signups", "events", "yearly_members", "group_admins",
          "members", "waitlist", "processed_events", "announcements", "attendance",
          "venues", "event_ledger", "finance_entries", "fund_entries", "group_links")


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
    main._pending.clear()
    with main.db_cursor() as cur:
        for table in TABLES:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
    assert main.init_tables()
    # 標準測試成員當作上線前就在的老朋友（不適用第一次零打免費）
    mark_regulars(REGULARS, GROUP, "G_OTHER")
    yield main


class FakeLine:
    """取代 LINE API，記錄機器人回覆與推播的內容（@ 會換成 @名稱）。"""

    def __init__(self, names: dict[str, str] | None = None):
        self.names = names or {}
        self.replies: list[str] = []
        self.pushes: list[tuple[str, str]] = []
        self.mentioned: list[list[str]] = []
        self.api = MagicMock()
        # 一次回覆多則時，用 NEXT 分隔
        self.api.reply_message.side_effect = lambda req: self.replies.append(
            "\n<NEXT>\n".join(self._render(m) for m in req.messages))
        self.api.push_message.side_effect = lambda req: self.pushes.append(
            (req.to, self._render(req.messages[0])))
        self.api.get_group_member_profile.side_effect = self._profile
        self.api.get_room_member_profile.side_effect = self._profile
        self.api.get_profile.side_effect = lambda uid: self._profile(None, uid)
        self.api.get_bot_info.return_value = SimpleNamespace(user_id="U_BOT")
        self.api.get_message_quota.return_value = SimpleNamespace(type="limited", value=200)
        self.api.get_message_quota_consumption.return_value = SimpleNamespace(total_usage=12)
        self.api.get_group_summary.side_effect = lambda gid: SimpleNamespace(group_name=f"群組{gid}")

    def _render(self, message) -> str:
        text = message.text
        substitution = getattr(message, "substitution", None) or {}
        ids = []
        for key, sub in substitution.items():
            uid = sub.mentionee.user_id
            ids.append(uid)
            text = text.replace("{" + key + "}", "@" + self.names.get(uid, uid))
        self.mentioned.append(ids)
        return text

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
        "U_D": "David",
        "U_E": "Emily",
        "U_NEW": "Newbie",
        "U_NEW2": "Rookie",
    })
    monkeypatch.setattr(main, "line_bot_api", fake.api)
    monkeypatch.setattr(main, "_bot_user_id", "U_BOT")
    return fake


def make_event(text: str, user_id: str, group_id: str = GROUP, mentions: list[str] | None = None,
               names: dict[str, str] | None = None, event_id: str | None = None):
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
    if group_id is None:  # 私訊
        source = SimpleNamespace(type="user", user_id=user_id)
    else:
        source = SimpleNamespace(type="group", group_id=group_id, user_id=user_id)
    return SimpleNamespace(source=source, message=message, reply_token="token",
                           webhook_event_id=event_id)


@pytest.fixture
def say(db, line):
    """模擬群組裡有人傳訊息，回傳機器人的回覆。"""
    def _say(user_id: str, text: str, mentions: list[str] | None = None,
             group_id: str = GROUP, event_id: str | None = None) -> str:
        before = len(line.replies)
        main.handle_message(make_event(text, user_id, group_id, mentions, line.names, event_id))
        return line.replies[-1] if len(line.replies) > before else ""
    return _say


@pytest.fixture
def dm(say):
    """模擬私訊機器人，回傳機器人的回覆。

    私訊記帳的回覆開頭會標社團（［群組G_TEST］），這裡預設拿掉；raw=True 保留原樣。
    """
    def _dm(user_id: str, text: str, raw: bool = False) -> str:
        result = say(user_id, text, group_id=None)
        if not raw and result.startswith("［"):
            result = result.split("］", 1)[1]
        return result
    return _dm


class Clock:
    """可控制的時間：預設 2026/03/10 11:00（台灣時間）。"""

    def __init__(self):
        self.now = main.datetime(2026, 3, 10, 11, 0, tzinfo=main.TW)

    def set(self, y: int, m: int, d: int, hour: int = 11) -> None:
        self.now = main.datetime(y, m, d, hour, 0, tzinfo=main.TW)

    def advance(self, **kwargs) -> None:
        self.now += main.timedelta(**kwargs)


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(main, "now_tw", lambda: c.now)
    monkeypatch.setattr(main, "today_tw", lambda: c.now.date())
    monkeypatch.setattr(main, "now_ts", lambda: int(c.now.timestamp()))
    return c
