"""完整 review 找到的問題，避免再發生。"""
from types import SimpleNamespace as NS

import pytest

import main
from tests.conftest import GROUP
from tests.helpers import balance, signup_count

TEMP = "G_TEMP"


def bind_temp(say, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    assert say("U_SUPER", "綁定社團 2", group_id=TEMP).startswith("✅")


def send(line, text, mentions, units):
    """用真實的 @ 位置送訊息。units：每個字元算幾格（UTF-16 或 Python 字元）。"""
    mentionees = []
    for uid, label in mentions:
        i = text.index(label)
        mentionees.append(NS(user_id=uid, index=units(text[:i]), length=units(label)))
    main.handle_message(NS(
        source=NS(type="group", group_id=GROUP, user_id="U_SUPER"), reply_token="t",
        webhook_event_id=None, message=NS(text=text, mention=NS(mentionees=mentionees))))


def utf16(s):
    return len(s.encode("utf-16-le")) // 2


@pytest.mark.parametrize("units", [utf16, len])
def test_emoji_names_in_mentions(say, line, units):
    say("U_B", "打球+1")
    send(line, "@小明🏸🏸🔥 +2", [("U_C", "@小明🏸🏸🔥")], units)
    assert signup_count("U_C") == 2
    send(line, "@小明🏸🏸🔥 -1", [("U_C", "@小明🏸🏸🔥")], units)
    assert signup_count("U_C") == 1
    send(line, "已繳 @小明🏸🏸🔥 @Bob 🔥", [("U_C", "@小明🏸🏸🔥"), ("U_B", "@Bob 🔥")], units)
    assert balance("U_C") == (0, 0) and balance("U_B") == (0, 0)


def test_delta_for_several_people_is_refused(say, line):
    say("U_B", "打球+1")
    send(line, "@Carol @David +1", [("U_C", "@Carol"), ("U_D", "@David")], utf16)
    assert signup_count("U_C") == 0 and signup_count("U_D") == 0  # 不會只加第一個人


def test_temp_group_must_finish_before_leaving(say, clock):
    bind_temp(say, clock)
    say("U_C", "打球+1", group_id=TEMP)
    assert "進行中" in say("U_SUPER", "解除綁定", group_id=TEMP)
    assert "進行中" in say("U_SUPER", "退出群組", group_id=TEMP)
    assert "進行中" in say("U_SUPER", "全部清零")  # 主群組清零也要等臨時群組結束
    say("U_SUPER", "活動取消", group_id=TEMP)
    say("U_SUPER", "確認", group_id=TEMP)
    assert balance("U_C") == (0, 0)
    assert say("U_SUPER", "解除綁定", group_id=TEMP).startswith("✅")


def test_admin_plus_then_minus_restores_trial(say):
    say("U_B", "打球+1")
    say("U_SUPER", "+1", mentions=["U_NEW"])
    assert balance("U_NEW") == (1, 60)
    say("U_SUPER", "-1", mentions=["U_NEW"])
    assert "第一次零打免費" in say("U_NEW", "+1")


def test_huge_settings_are_refused(say, dm):
    for text in ("設定單價 99999999999", "設定報名人數上限 99999999999"):
        assert say("U_SUPER", text).startswith("❌"), text
    assert say("U_B", "打球+1").startswith("🏸")
    for text in ("設定單次上限 99999999999", "設定會費 季繳 99999999999",
                 "設定場地 光武 場地費99999999999"):
        assert dm("U_SUPER", text).startswith("❌"), text


def test_venue_needs_a_name(say, dm):
    say("U_B", "打球+1")
    for text in ("設定場地 場地費500 零打100", "設定場地光武 場地費500"):
        assert dm("U_SUPER", text).startswith("❌ 少了場地名稱"), text
    assert main.get_venues(GROUP) == []


def test_private_signup_is_refused(say, dm):
    for text in ("+1", "打球+1", "-1"):
        assert "球友群組" in dm("U_B", text), text
    assert say("U_SUPER", "全部帳單") == "✅ 目前無欠款"


def test_same_name_is_not_guessed(say):
    say("U_B", "打球+1")
    say("U_C", "+1")
    with main.db_cursor() as cur:
        cur.execute("UPDATE users SET name='小明' WHERE user_id IN ('U_B', 'U_C')")
    assert say("U_SUPER", "已繳 小明").startswith("❌")
    assert balance("U_B") == (1, 60) and balance("U_C") == (1, 60)


def test_member_removed_after_calibration_keeps_balance(say, dm):
    say("U_B", "打球+1")
    dm("U_SUPER", "設定會費 季繳 1500")
    say("U_SUPER", "季繳加入", mentions=["U_C"])
    dm("U_SUPER", "設定經費 5000")
    say("U_SUPER", "會員移除", mentions=["U_C"])
    assert main.fund_balance(GROUP) == 5000


def test_connection_slot_returned_when_pool_rebuilt(db):
    before = main._conn_slots._value
    with main.db_cursor():
        main._reset_pool()
    assert main._conn_slots._value == before
    with main.db_cursor() as cur:
        cur.execute("SELECT 1")
