"""活動取消與出席統計。"""
import main
from tests.conftest import GROUP
from tests.helpers import balance, waitlist


# ── 活動取消 ──────────────────────────────────────────────────────

def test_cancel_refunds_everyone(say, line):
    say("U_SUPER", "設定報名人數上限 4")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_B", "打球+1")
    say("U_A", "+1")        # 會員帶朋友（付費）
    say("U_NEW", "+1")      # 新朋友第一次免費
    say("U_C", "+1")        # 候補
    before = balance("U_D")
    assert say("U_SUPER", "活動取消").startswith("⚠️ 確定要「活動取消」嗎？")
    reply = say("U_SUPER", "確認")
    assert reply.startswith("❌ 本場活動取消，大家這一場的費用都已退回")
    assert sorted(line.mentioned[-1]) == ["U_A", "U_B", "U_C", "U_NEW"]  # 報名和候補的人都 @
    assert balance("U_A") == (0, 0)
    assert balance("U_B") == (0, 0)
    assert balance("U_NEW") == (0, 0)
    assert balance("U_D") == before
    assert waitlist() == []
    assert not main.is_event_active(GROUP)
    # 新朋友的第一次免費資格退回
    say("U_B", "打球+1")
    assert "第一次零打免費" in say("U_NEW", "+1")


def test_cancel_keeps_earlier_debts(say):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    say("U_B", "打球+1")
    say("U_SUPER", "活動取消")
    say("U_SUPER", "確認")
    assert balance("U_B") == (1, 60)  # 上一場的帳還在


def test_cancel_admin_added_newcomer_restores_trial(say):
    say("U_A", "打球+1")
    say("U_SUPER", "+1", mentions=["U_NEW"])  # 管理員代報：收費、用掉資格
    say("U_SUPER", "活動取消")
    say("U_SUPER", "確認")
    assert balance("U_NEW") == (0, 0)
    say("U_A", "打球+1")
    assert "第一次零打免費" in say("U_NEW", "+1")  # 那場沒打成，資格還在


def test_cancel_requires_admin_and_event(say):
    say("U_A", "打球+1")
    assert say("U_A", "活動取消") == ""
    say("U_SUPER", "活動結束")
    say("U_SUPER", "活動取消")
    assert say("U_SUPER", "確認") == "目前沒有進行中的活動"


def test_cancel_expires_without_confirmation(say, clock):
    say("U_A", "打球+1")
    say("U_SUPER", "活動取消")
    clock.advance(seconds=61)
    assert say("U_SUPER", "確認") == ""
    assert main.is_event_active(GROUP)


# ── 出席統計 ──────────────────────────────────────────────────────

def _play(say, clock, day, players, end="活動結束"):
    clock.set(2026, 3, day)
    say(players[0], "打球+1")
    for uid in players[1:]:
        say(uid, "+1")
    if end:
        say("U_SUPER", end)
        if end == "活動取消":
            say("U_SUPER", "確認")


def test_monthly_ranking(say, clock):
    _play(say, clock, 3, ["U_A", "U_B", "U_C"])
    _play(say, clock, 10, ["U_A", "U_B"])
    _play(say, clock, 17, ["U_A"])
    _play(say, clock, 24, ["U_C"], end="活動取消")  # 取消的場次不算
    clock.set(2026, 3, 25)
    assert say("U_D", "出席統計") == (
        "📊 2026 年 3 月出席排行（共 3 場）\n\n"
        "🥇 Alice 3 場\n"
        "🥈 Bobby 2 場\n"
        "🥉 Carol 1 場"
    )


def test_ties_share_rank_and_friends_not_counted(say, clock):
    _play(say, clock, 3, ["U_A", "U_B"])
    clock.set(2026, 3, 10)
    say("U_A", "打球+1")
    say("U_B", "+3")  # 帶兩位朋友，Bobby 本人只算一場
    say("U_C", "+1")
    say("U_SUPER", "活動結束")
    text = say("U_D", "出席統計")
    assert "🥇 Alice 2 場\n🥇 Bobby 2 場\n🥉 Carol 1 場" in text


def test_member_who_gave_up_slot_not_counted(say, clock):
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    _play(say, clock, 3, ["U_B"])  # Alice 自動上名單
    clock.set(2026, 3, 10)
    say("U_B", "打球+1")
    say("U_A", "-1")  # Alice 讓出名額
    say("U_SUPER", "活動結束")
    assert "Alice 1 場" in say("U_D", "出席統計")


def test_yearly_ranking_and_my_attendance(say, clock):
    clock.set(2026, 2, 5)
    say("U_A", "打球+1")
    say("U_SUPER", "活動結束")
    _play(say, clock, 3, ["U_A", "U_B"])
    clock.set(2026, 3, 20)
    assert "📊 2026 年出席排行（共 2 場）" in say("U_D", "出席統計 2026")
    assert say("U_A", "我的出席") == "📊 Alice 的出席\n今年：2 場（共 2 場）\n本月：1 場（共 1 場）"
    assert say("U_D", "出席統計 2025") == "📊 2025 年還沒有出席紀錄"


def test_paid_keeps_attendance(say, clock):
    _play(say, clock, 3, ["U_A"])
    say("U_SUPER", "已繳", mentions=["U_A"])
    assert "Alice 1 場" in say("U_D", "出席統計")
