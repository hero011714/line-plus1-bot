"""管理員：在自己的社團擁有接近超級管理員的權限，只限那個社團。"""
import main
from tests.conftest import GROUP
from tests.helpers import balance

HX = "G_HX"  # 你自己的華夏金城社團


def setup_two_clubs(say, clock):
    say("U_C", "打球+1")  # 凌陽（主群組）
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    say("U_C", "打球+1", group_id=HX)  # 第一次會提醒綁定
    say("U_C", "打球+1", group_id=HX)  # 獨立社團
    say("U_SUPER", "活動結束", group_id=HX)
    clock.advance(minutes=5)
    assert say("U_SUPER", "設定管理員", mentions=["U_A"]) == "✅ Alice 是「群組G_TEST」的管理員"


def test_assign_and_list(say, clock):
    setup_two_clubs(say, clock)
    names = say("U_C", "管理員名單")
    assert "社長Willie（超級管理員）" in names and "Alice（管理員）" in names
    assert main.is_leader("U_A", GROUP) and not main.is_leader("U_A", HX)


def test_leader_powers_in_own_club(say, clock):
    setup_two_clubs(say, clock)
    assert say("U_A", "狀態").startswith("📊 系統狀態（群組G_TEST）")
    assert say("U_A", "設定單價 80").startswith("✅ 單價已設定為 80 元")  # 也是管理員
    say("U_B", "打球+1")
    assert say("U_A", "已繳", mentions=["U_B"]).startswith("✅ 已清除 Bobby")
    assert "管理員指令" in say("U_A", "幫助")


def test_leader_limits(say, clock):
    setup_two_clubs(say, clock)
    assert say("U_A", "全部帳單") == ""  # 會看到其他社團
    assert say("U_A", "退出群組") == ""  # 會刪掉整個社團
    assert say("U_A", "取消管理員") == ""
    assert say("U_A", "狀態", group_id=HX) == ""  # 別的社團沒有權限
    assert say("U_A", "設定單價 1", group_id=HX) == ""


def test_leader_private_finance_only_own_club(say, dm, clock):
    setup_two_clubs(say, clock)
    assert "社團經費" in dm("U_A", "幫助")
    assert "✅ 場地已設定" in dm("U_A", "設定場地 晴天 場地費1040 零打200")
    assert main.get_venues(GROUP)[0].name == "晴天"
    assert main.get_venues(HX) == []  # 沒動到你的社團
    listing = dm("U_A", "管理群組")
    assert "群組G_TEST" in listing and HX not in listing
    assert dm("U_A", "管理群組 2") == listing  # 只有一個可選，選不到別的
    assert dm("U_A", "盈虧統計").startswith("📊 ")
    assert dm("U_B", "盈虧統計") == ""  # 一般人不行


def test_super_still_sees_both(say, dm, clock):
    setup_two_clubs(say, clock)
    listing = dm("U_SUPER", "管理群組")
    assert "群組G_TEST" in listing and "群組G_HX" in listing


def test_transfer_leadership(say, clock):
    setup_two_clubs(say, clock)
    assert say("U_B", "設定管理員", mentions=["U_C"]) == ""  # 不是管理員不能指定
    reply = say("U_A", "設定管理員", mentions=["U_B"])
    assert reply == "✅ 管理員已交接給 Bobby（Alice 卸任）"
    assert say("U_A", "狀態") == ""  # Alice 卸任
    assert say("U_B", "狀態").startswith("📊")
    assert say("U_B", "設定管理員", mentions=["U_C", "U_D"]).startswith("❌")  # 只能一位


def test_super_can_replace_and_remove(say, clock):
    setup_two_clubs(say, clock)
    assert "Alice 卸任" in say("U_SUPER", "設定管理員", mentions=["U_C"])
    assert say("U_SUPER", "取消管理員") == "✅ 已取消管理員"
    assert main.get_leader(GROUP) is None
    assert say("U_SUPER", "取消管理員") == "這個社團目前沒有管理員"


def test_leader_binds_temp_group_to_own_club(say, clock):
    setup_two_clubs(say, clock)
    reply = say("U_A", "綁定社團", group_id="G_TEMP")
    assert reply.startswith("✅ 這個群組已綁定到「群組G_TEST」")
    say("U_B", "打球+1", group_id="G_TEMP")
    assert balance("U_B") == (1, 60)
    assert "進行中" in say("U_A", "解除綁定", group_id="G_TEMP")
    say("U_A", "活動結束", group_id="G_TEMP")
    assert say("U_A", "解除綁定", group_id="G_TEMP").startswith("✅ 已解除綁定")


def test_per_club_max_per_action(say, dm, clock):
    setup_two_clubs(say, clock)
    assert dm("U_A", "設定單次上限 3") == "✅ 單次最多 +3"
    say("U_B", "打球+1")
    assert say("U_C", "+4") == "⚠️ 單次最多 +3 次"
    say("U_B", "打球+1", group_id=HX)
    assert say("U_C", "+4", group_id=HX).startswith("✅")  # 你的社團不受影響


def test_old_global_max_per_action_still_applies(say, db, clock):
    with main.db_cursor() as cur:  # 舊版存在 "default"
        main._set_config(cur, "default", "max_per_action", 2)
    say("U_B", "打球+1")
    assert say("U_C", "+3") == "⚠️ 單次最多 +2 次"


def test_clear_all_balances(say, clock):
    setup_two_clubs(say, clock)  # Carol 在兩個社團都有帳
    say("U_B", "打球+1")
    say("U_A", "+1")
    assert say("U_A", "全部清零").startswith("⚠️ 還有進行中的活動")
    say("U_A", "活動結束")
    assert say("U_B", "全部清零") == ""  # 一般人不行
    prompt = say("U_A", "全部清零")
    assert "共 3 人、180 元" in prompt and "不會記成收入" in prompt
    assert say("U_A", "確認") == "✅ 已把 3 人的帳目清為 0（不算收入，社團經費不變）"
    assert balance("U_B") == (0, 0) and balance("U_C") == (0, 0)
    assert balance("U_C", HX)[0] == 1  # 別的社團不受影響
    assert main.fund_balance(GROUP) == 0
    assert say("U_SUPER", "全部清零") == "目前沒有人有帳目"
