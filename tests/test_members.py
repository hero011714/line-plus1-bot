"""會員方案：期間計算、自動上名單、到期提醒。"""
from datetime import date

import pytest

import main
from tests.conftest import GROUP
from tests.helpers import balance, signup_count, waitlist

D = date


@pytest.mark.parametrize("plan,today,current_end,year,expected", [
    # 新加入：從當月開始，最晚到 12 月底；年繳就是 1～12 月
    ("季繳", D(2026, 3, 10), None, None, (D(2026, 3, 1), D(2026, 5, 31))),
    ("半年繳", D(2026, 3, 10), None, None, (D(2026, 3, 1), D(2026, 8, 31))),
    ("年繳", D(2026, 3, 10), None, None, (D(2026, 1, 1), D(2026, 12, 31))),
    ("半年繳", D(2026, 8, 5), None, None, (D(2026, 8, 1), D(2026, 12, 31))),
    ("季繳", D(2026, 11, 20), None, None, (D(2026, 11, 1), D(2026, 12, 31))),
    ("季繳", D(2026, 12, 1), None, None, (D(2026, 12, 1), D(2026, 12, 31))),
    # 續約：從原到期的下個月接著算
    ("季繳", D(2026, 3, 15), D(2026, 3, 31), None, (D(2026, 4, 1), D(2026, 6, 30))),
    ("年繳", D(2026, 12, 20), D(2026, 12, 31), None, (D(2027, 1, 1), D(2027, 12, 31))),
    ("季繳", D(2026, 12, 20), D(2026, 12, 31), None, (D(2027, 1, 1), D(2027, 3, 31))),
    ("年繳", D(2026, 2, 1), D(2026, 3, 31), None, (D(2026, 4, 1), D(2026, 12, 31))),
    # 已到期的人重新加入，跟新加入一樣
    ("季繳", D(2026, 6, 10), D(2026, 3, 31), None, (D(2026, 6, 1), D(2026, 8, 31))),
    # 指定年份
    ("年繳", D(2026, 12, 5), None, 2027, (D(2027, 1, 1), D(2027, 12, 31))),
    ("年繳", D(2026, 12, 5), D(2027, 12, 31), 2027, None),
])
def test_membership_period(plan, today, current_end, year, expected):
    assert main.membership_period(plan, current_end, today, year) == expected


def test_add_member_replies(say):
    reply = say("U_SUPER", "年繳加入", mentions=["U_A"])
    assert reply == "✅ Alice 年繳加入：2026/01～2026/12（12/31 到期）\n（從下一場開始列入名單）"
    reply = say("U_SUPER", "季繳加入 我")
    assert "✅ 社長Willie 季繳加入：2026/03～2026/05（05/31 到期）" in reply
    assert "Alice 年繳" in say("U_C", "會員名單")  # 所有人都能看


def test_renewal(say, clock):
    say("U_SUPER", "季繳加入", mentions=["U_A"])
    clock.set(2026, 5, 20)
    reply = say("U_SUPER", "季繳加入", mentions=["U_A"])
    assert "✅ Alice 季繳續約：2026/06～2026/08（08/31 到期）" in reply


def test_next_year_membership(say, clock):
    clock.set(2026, 12, 5)
    say("U_SUPER", "年繳加入 2027", mentions=["U_A"])
    assert "（尚未開始）" in say("U_C", "會員名單")
    opened = say("U_B", "打球+1")
    assert "Alice" not in opened  # 還沒開始的會員不會上名單
    reply = say("U_SUPER", "年繳加入 2027", mentions=["U_A"])
    assert "不需再登記" in reply


def test_member_limit(say):
    say("U_SUPER", "設定報名人數上限 2")
    reply = say("U_SUPER", "年繳加入", mentions=["U_A", "U_B", "U_C"])
    assert "✅ Alice" in reply and "✅ Bobby" in reply
    assert "⚠️ Carol：會員已達上限（2/2）" in reply
    # 續約不受上限影響
    assert "續約" in say("U_SUPER", "年繳加入 2027", mentions=["U_A"])


def test_limit_cannot_go_below_members(say):
    say("U_SUPER", "年繳加入", mentions=["U_A", "U_B", "U_C"])
    assert say("U_SUPER", "設定報名人數上限 2") == "⚠️ 目前有 3 位會員，上限不能低於 3 人"
    assert main.get_signup_limit(GROUP) == 10


def test_members_auto_listed_on_open(say, line):
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_SUPER", "季繳加入", mentions=["U_B"])
    opened = say("U_C", "打球+1")
    assert "會員已自動列入名單，如果不能來，請提早打 -1，方便安排補位" in opened
    assert "1. @Alice [年繳]" in opened
    assert "2. @Bobby [季繳]" in opened
    assert "3. Carol" in opened
    assert sorted(line.mentioned[-1]) == ["U_A", "U_B"]  # 只 @ 會員
    assert balance("U_A") == (1, 0)  # 會員記次數、不收費
    assert balance("U_C") == (1, 60)


def test_member_minus_plus_rules(say):
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_B", "打球+1")
    say("U_A", "+1")  # 帶一位朋友：收零打費
    assert balance("U_A") == (2, 60)
    say("U_A", "-1")  # 先扣掉付費的那位
    assert balance("U_A") == (1, 0)
    say("U_A", "-1")  # 本人讓出名額
    assert balance("U_A") == (0, 0) and signup_count("U_A") == 0
    say("U_A", "+1")  # 本人回來：免費
    assert balance("U_A") == (1, 0)


def test_member_rejoin_needs_space(say):
    say("U_SUPER", "設定報名人數上限 2")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_B", "打球+1")
    say("U_A", "-1")
    say("U_C", "+1")  # Carol 補上空位
    assert say("U_A", "+1").startswith("⏳ Alice 已加入候補")
    say("U_C", "-1")
    assert balance("U_A") == (1, 0)  # 遞補回來仍是本人、免費
    assert waitlist() == []


def test_member_opener_not_charged_twice(say):
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    opened = say("U_A", "打球+1")
    assert "已報名 1／10 人" in opened
    assert balance("U_A") == (1, 0)


def test_non_member_opener_waitlisted_when_members_fill(say):
    say("U_SUPER", "設定報名人數上限 1")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    opened = say("U_B", "打球+1")
    assert "⏳ Bobby 名額已滿，已排入候補" in opened
    assert waitlist() == ["U_B"]
    assert balance("U_B") == (0, 0)


def test_member_added_mid_event_starts_next_event(say, clock):
    say("U_B", "打球+1")
    clock.advance(minutes=1)
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_A", "+1")  # 這一場還是零打
    assert balance("U_A") == (1, 60)
    say("U_SUPER", "活動結束")
    assert "[年繳]" in say("U_B", "打球+1")


def test_balance_and_bill_with_members(say):
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_B", "打球+1")
    assert say("U_A", "查帳") == "Alice 目前 1 次，應繳 0 元（年繳會員，12/31 到期）"
    bill = say("U_C", "群組帳單")
    assert "Alice" not in bill and "Bobby: 1次 / 60元" in bill
    say("U_A", "+1")
    assert "Alice: 2次 / 60元" in say("U_C", "群組帳單")


def test_remove_members(say):
    say("U_SUPER", "年繳加入", mentions=["U_A", "U_B"])
    assert say("U_SUPER", "會員移除", mentions=["U_A"]) == "✅ 已將 Alice 移出會員"
    assert say("U_SUPER", "年繳移除", mentions=["U_A"]) == "⚠️ Alice 不是會員"  # 舊指令仍可用
    assert say("U_SUPER", "會員全部移除").startswith("⚠️ 確定要「會員全部移除」嗎？")
    assert say("U_SUPER", "確認") == "✅ 已移除全部 1 位會員"
    assert say("U_C", "會員名單") == "👥 目前沒有會員"


# ── 到期提醒 ──────────────────────────────────────────────────────

def test_reminders_lifecycle(say, line, clock):
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_SUPER", "季繳加入", mentions=["U_B"])  # 3～5 月

    clock.set(2026, 5, 24)
    main.run_daily_tasks(force=True)
    gid, text = line.pushes[-1]
    assert gid == GROUP
    assert "@Bobby 季繳 05/31 到期（剩 7 天）" in text and "Alice" not in text
    assert line.mentioned[-1] == ["U_B"]
    main.run_daily_tasks(force=True)
    assert len(line.pushes) == 1  # 不重複提醒

    clock.set(2026, 5, 31)
    main.run_daily_tasks(force=True)
    assert "@Bobby 季繳 今天到期，明天起恢復零打計費" in line.pushes[-1][1]

    clock.set(2026, 6, 1)
    main.run_daily_tasks(force=True)
    assert len(line.pushes) == 2  # 已經在最後一天通知過，移除時不再發
    assert main.get_membership("U_B", GROUP) is None
    opened = say("U_C", "打球+1")
    assert "Bobby" not in opened and "[年繳]" in opened


def test_missed_reminders_send_expired_notice(say, line, clock):
    say("U_SUPER", "季繳加入", mentions=["U_B"])
    clock.set(2026, 6, 3)
    main.run_daily_tasks(force=True)
    assert "@Bobby 季繳 已於 05/31 到期，已移出會員" in line.pushes[-1][1]
    assert say("U_C", "會員名單") == "👥 目前沒有會員"


def test_renewal_resets_reminders(say, line, clock):
    say("U_SUPER", "季繳加入", mentions=["U_B"])
    clock.set(2026, 5, 25)
    main.run_daily_tasks(force=True)
    say("U_SUPER", "季繳加入", mentions=["U_B"])  # 續到 8/31
    clock.set(2026, 8, 25)
    main.run_daily_tasks(force=True)
    assert "08/31 到期" in line.pushes[-1][1]


def test_no_reminders_before_10am(say, line, clock):
    say("U_SUPER", "季繳加入", mentions=["U_B"])
    clock.set(2026, 5, 25, hour=8)
    main._last_daily_run = 0
    main.run_daily_tasks()
    assert line.pushes == []
    clock.set(2026, 5, 25, hour=10)
    main._last_daily_run = 0
    main.run_daily_tasks()
    assert len(line.pushes) == 1


def test_reminder_push_failure_retries_next_time(say, line, clock):
    say("U_SUPER", "季繳加入", mentions=["U_B"])
    clock.set(2026, 5, 25)
    line.api.push_message.side_effect = RuntimeError("quota")
    main.run_daily_tasks(force=True)
    line.api.push_message.side_effect = lambda req: line.pushes.append((req.to, line._render(req.messages[0])))
    main.run_daily_tasks(force=True)
    assert len(line.pushes) == 1


# ── 自動報名設定 ──────────────────────────────────────────────────

def test_member_can_opt_out_of_auto_listing(say, clock):
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    reply = say("U_A", "自動報名 關")
    assert reply == "✅ Alice 之後開團不會自動列入名單，想打的那場自己 +1（會員一樣免費）"
    assert "（不自動報名）" in say("U_C", "會員名單")
    clock.advance(minutes=1)
    opened = say("U_B", "打球+1")
    assert "Alice" not in opened
    say("U_A", "+1")  # 自己報名：本人免費、標示會員
    assert balance("U_A") == (1, 0)
    assert "Alice [年繳]" in say("U_C", "名單")
    say("U_SUPER", "活動結束")
    assert say("U_A", "自動報名 開") == "✅ Alice 之後開團會自動列入名單"
    assert "Alice [年繳]" in say("U_B", "打球+1")


def test_admin_sets_auto_join_for_others(say):
    say("U_SUPER", "年繳加入", mentions=["U_A", "U_B"])
    reply = say("U_SUPER", "自動報名 關", mentions=["U_A", "U_C"])
    assert "✅ Alice 之後開團不會自動列入名單" in reply
    assert "⚠️ Carol 目前不是會員" in reply
    say("U_B", "自動報名 關", mentions=["U_A"])  # 非管理員 @ 別人：只改自己
    opened = say("U_C", "打球+1")
    assert "Alice" not in opened and "Bobby" not in opened


def test_opted_out_member_rules(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    dm("U_SUPER", "設定場地 平價 場地費160 零打120 只收零打")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_A", "不要自動報名")
    clock.advance(minutes=1)
    say("U_B", "打球+1 平價")
    say("U_A", "+1")  # 只收零打的場地：會員也要付錢
    assert balance("U_A") == (1, 120)


def test_opted_out_member_promoted_from_waitlist_free(say, clock):
    say("U_SUPER", "設定報名人數上限 1")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_A", "自動報名 關")
    clock.advance(minutes=1)
    say("U_B", "打球+1")
    assert say("U_A", "+1").startswith("⏳ Alice 已加入候補")
    say("U_B", "-1")
    assert balance("U_A") == (1, 0)


def test_non_member_auto_join_setting(say):
    assert say("U_C", "自動報名 關") == "⚠️ Carol 目前不是會員，這個設定只對會員有效"
