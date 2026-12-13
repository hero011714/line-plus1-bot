"""帳單、繳費、管理員權限、二次確認。"""
import main
from tests.conftest import GROUP
from tests.helpers import balance


def test_paid_with_self_and_mentions(say):
    say("U_SUPER", "打球+1")
    say("U_A", "+1")
    assert say("U_SUPER", "已繳 我", mentions=["U_A"]) == "✅ 已清除 @Alice, @社長Willie 的帳目（目前 0 次）"
    assert balance("U_SUPER") == (0, 0) and balance("U_A") == (0, 0)
    assert say("U_C", "群組帳單") == "✅ 目前無欠款"


def test_paid_can_target_super_admin(say):
    say("U_SUPER", "打球+1")
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    assert "@社長Willie" in say("U_A", "已繳", mentions=["U_SUPER"])
    assert balance("U_SUPER") == (0, 0)


def test_paid_by_plain_name_and_errors(say):
    say("U_B", "打球+1")
    assert say("U_SUPER", "已繳 Bobby") == "✅ 已清除 @Bobby 的帳目（目前 0 次）"
    assert say("U_SUPER", "已繳").startswith("❌")
    assert say("U_SUPER", "已繳 不存在的人").startswith("❌")


def test_settings_validation(say):
    assert say("U_SUPER", "設定單價 abc") == "❌ 格式錯誤，請輸入：設定單價 數字"
    assert say("U_SUPER", "設定報名人數上限 0") == "❌ 格式錯誤，請輸入：設定報名人數上限 數字"
    assert say("U_SUPER", "設定活動時間 x") == "❌ 格式錯誤，請輸入：設定活動時間 小時"


def test_all_bills_across_groups(say):
    say("U_A", "打球+1")
    say("U_B", "打球+1", group_id="G_OTHER")
    text = say("U_SUPER", "全部帳單")
    assert "【群組G_TEST】" in text and "【群組G_OTHER】" in text
    assert text.index("Alice") > text.index("【群組G_TEST】")


def test_status(say):
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_B", "打球+1")
    text = say("U_SUPER", "狀態")
    assert "報名人數：2 / 10 人" in text and "會員：1 人" in text


# ── 管理員權限 ────────────────────────────────────────────────────

def test_non_admin_cannot_use_admin_commands(say):
    say("U_A", "打球+1")
    for command in ("設定單價 10", "已繳 我", "年繳加入 我", "會員全部移除", "活動結束"):
        assert say("U_A", command) == "", command
    assert say("U_A", "管理員加入", mentions=["U_B"]) == ""
    assert main.get_price(GROUP) == 60


def test_group_admin_chain(say):
    assert say("U_SUPER", "管理員加入", mentions=["U_A"]) == "✅ 已將 @Alice 設為管理員"
    assert say("U_A", "管理員加入", mentions=["U_B"]) == "✅ 已將 @Bobby 設為管理員"
    assert say("U_B", "設定單價 70").startswith("✅ 單價已設定為 70 元")
    names = say("U_C", "管理員名單")
    assert "社長Willie（超級管理員）" in names and "Alice" in names and "Bobby" in names
    assert say("U_B", "管理員移除", mentions=["U_A"]) == "✅ 已將 @Alice 移除管理員"
    assert say("U_A", "設定單價 10") == ""
    assert "無法移除" in say("U_B", "管理員移除", mentions=["U_SUPER"])


def test_group_admin_is_per_group(say):
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    assert say("U_A", "設定單價 70", group_id="G_OTHER") == ""


def test_high_risk_commands_super_only(say):
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    say("U_B", "打球+1")
    for command in ("重置全部", "全部帳單", "退出群組", "狀態"):
        assert say("U_A", command) == "", command
    assert balance("U_B") == (1, 60)


# ── 二次確認 ──────────────────────────────────────────────────────

def test_reset_requires_confirmation(say, clock):
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    say("U_SUPER", "年繳加入", mentions=["U_C"])
    say("U_B", "打球+1")
    assert say("U_SUPER", "重置全部").startswith("⚠️ 確定要「重置全部」嗎？")
    assert say("U_A", "確認") == ""  # 別人回確認無效
    assert balance("U_B") == (1, 60)
    assert say("U_SUPER", "確認").startswith("✅ 已清除本群組所有紀錄資料")
    assert balance("U_B") == (0, 0)
    assert main.is_group_admin("U_A", GROUP)
    assert main.get_membership("U_C", GROUP) is not None  # 會員保留
    assert say("U_SUPER", "確認") == ""  # 只能用一次


def test_confirmation_expires(say, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "重置全部")
    clock.advance(seconds=61)
    assert say("U_SUPER", "確認") == ""
    assert balance("U_B") == (1, 60)


def test_leave_group_after_confirmation(say, line):
    say("U_B", "打球+1")
    say("U_SUPER", "退出群組")
    assert say("U_SUPER", "確認") == "👋 已清除所有資料，即將退出群組..."
    line.api.leave_group.assert_called_once_with(GROUP)
    assert balance("U_B") == (0, 0)
    with main.db_cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM users WHERE group_id=%s", (GROUP,))
        assert cur.fetchone()[0] == 0


# ── 幫助 ──────────────────────────────────────────────────────────

def test_help_by_role(say):
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    member, admin, sup = say("U_C", "幫助"), say("U_A", "幫助"), say("U_SUPER", "幫助")
    assert "管理員指令" not in member and "打球+1" in member
    assert "管理員指令" in admin and "超級管理員指令" not in admin
    assert "超級管理員指令" in sup
    for text in (member, admin, sup):
        assert "開團設定" not in text and "測試" not in text and "今天打球" not in text


def test_removed_commands_do_nothing(say):
    for command in ("開團設定查看", "開團設定關閉", "測試", "開團功能測試"):
        assert say("U_SUPER", command) == "", command


def test_command_format_errors(say):
    assert say("U_SUPER", "季繳加入").startswith("❌ 請使用「季繳加入 @人」")
    assert say("U_SUPER", "會員移除").startswith("❌ 請使用「會員移除 @人」")
    assert say("U_SUPER", "管理員加入").startswith("❌ 請使用「管理員加入 @人」")
    assert "已是超級管理員" in say("U_SUPER", "管理員加入", mentions=["U_SUPER"])


def test_empty_states(say):
    assert say("U_SUPER", "全部帳單") == "✅ 目前無欠款"
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_A", "打球+1")
    assert "目前無人報名" in say("U_A", "-1")
    assert say("U_A", "-1") == "請先「+1」報名"
