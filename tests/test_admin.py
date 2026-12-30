"""帳單、繳費、管理員權限、二次確認。"""
import main
from tests.conftest import GROUP
from tests.helpers import balance


def test_paid_with_self_and_mentions(say):
    say("U_SUPER", "打球+1")
    say("U_A", "+1")
    assert say("U_SUPER", "已繳 我", mentions=["U_A"]) == (
        "✅ 已清除 Alice, 社長Willie 的帳目（目前 0 次）\n💰 收到 120 元，已記入社團經費")
    assert main.fund_balance(GROUP) == 120
    assert balance("U_SUPER") == (0, 0) and balance("U_A") == (0, 0)
    assert say("U_C", "群組帳單") == "✅ 目前無欠款"


def test_paid_can_target_super_admin(say):
    say("U_SUPER", "打球+1")
    say("U_SUPER", "設定管理員", mentions=["U_A"])
    assert "社長Willie" in say("U_A", "已繳", mentions=["U_SUPER"])
    assert balance("U_SUPER") == (0, 0)


def test_paid_by_plain_name_and_errors(say):
    say("U_B", "打球+1")
    assert say("U_SUPER", "已繳 Bobby").startswith("✅ 已清除 Bobby 的帳目（目前 0 次）")
    assert say("U_SUPER", "已繳").startswith("❌")
    assert say("U_SUPER", "已繳 不存在的人").startswith("❌")


def test_settings_validation(say):
    assert say("U_SUPER", "設定單價 abc") == "❌ 格式錯誤，請輸入：設定單價 數字"
    assert say("U_SUPER", "設定報名人數上限 0") == "❌ 格式錯誤，請輸入：設定報名人數上限 數字"
    assert say("U_SUPER", "設定活動時間 3") == "活動已改成不會自動結束，打完球請打「活動結束」"


def test_all_bills_across_groups(say):
    say("U_A", "打球+1")
    assert "還沒綁定社團" in say("U_B", "打球+1", group_id="G_OTHER")  # 第一次先提醒
    say("U_B", "打球+1", group_id="G_OTHER")
    text = say("U_SUPER", "全部帳單")
    assert "【群組G_TEST】" in text and "【群組G_OTHER】" in text
    assert text.index("Alice") > text.index("【群組G_TEST】")


def test_status(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    dm("U_SUPER", "設定場地 晴天 場地費1040 零打200")
    dm("U_SUPER", "設定會費 年繳 7000")
    say("U_SUPER", "設定管理員", mentions=["U_A"])
    say("U_SUPER", "年繳加入", mentions=["U_A", "U_B"])
    say("U_SUPER", "設定社團公告\n每週二 20:00 晴天羽球館")
    say("U_B", "自動報名 關")
    clock.advance(minutes=5)
    say("U_C", "打球+1 晴天")
    say("U_A", "-1")
    say("U_D", "+1")
    main.note_ping()
    text = say("U_SUPER", "狀態")
    assert text == (
        "📊 系統狀態（群組G_TEST）\n\n"
        "🏟 場地\n"
        "  晴天 🟢 進行中（2 人）｜本月 1 場\n"
        "  未指定場地｜本月 1 場\n"
        "  👉 打場地名稱（例如「晴天」）看詳細\n\n"
        "🖥 系統\n"
        f"  💾 資料庫 {text.split('💾 資料庫 ')[1].split('／')[0]}／500 MB\n"
        "  ⏱ cron 最後 ping：03/10 11:10（剛剛）\n"
        "  📨 LINE 推播：本月已用 12／200 則\n"
        f"  🔖 版本 未知｜啟動於 {text.split('啟動於 ')[1]}"
    )

    detail = say("U_SUPER", "晴天")
    assert detail.startswith("🏟 晴天\n\n⚙️ 設定\n  場地費 1040、零打 200、會員免費")
    assert "人數上限 10｜單次最多 +10" in detail
    assert "會費 年繳 7,000" in detail
    assert "🟢 進行中：03/10（二）開團｜報名 2／10，剩 8 位" in detail
    assert "會員在名單上 0 位，1 位讓出" in detail
    assert "本月 1 場｜平均 2.0 人" in detail
    assert "最近一場 03/10（二）：2 人" in detail
    assert "群組欠款 460 元（2 人）" in detail  # Carol 60+200、David 200
    assert "👥 會員 2 位\n  年繳 2｜不自動報名 1 位\n  30 天內沒有人到期" in detail
    assert "管理員：Alice" in detail
    assert "社團公告：已設定（每週二 20:00 晴天羽球館）" in detail  # 剛好 15 字，不加…
    other = say("U_SUPER", "未指定場地")
    assert other.startswith("🏟 未指定場地") and "目前進行中的是「晴天」" in other
    assert say("U_SUPER", "火星") == ""  # 不是場地名稱就不回應
    assert say("U_B", "晴天") == ""  # 其他人不行


def test_venue_detail_cash_only_venue(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    dm("U_SUPER", "設定場地 華夏金城 場地費160 零打120 只收零打")
    detail = dm("U_SUPER", "華夏金城")  # 私訊也能查
    assert "場地費 160、零打 120、只收零打" in detail
    assert "👥 這個場地只收零打，會員不會自動列入" in detail
    assert "本月還沒有場次" in detail and "會費" not in detail


def test_status_ping_warning_and_private(say, dm, clock):
    say("U_C", "打球+1")
    text = say("U_SUPER", "狀態")
    assert "還沒收到過 ping" in text
    main._last_ping_saved = 0
    main.note_ping()
    clock.advance(hours=1)
    assert "超過 30 分鐘沒有 ping" in say("U_SUPER", "狀態")
    assert dm("U_SUPER", "狀態").startswith("📊 系統狀態（群組G_TEST）")  # 私訊也能看
    assert say("U_B", "狀態") == ""  # 其他人不行


def test_private_group_settings(say, dm):
    say("U_C", "打球+1")
    assert dm("U_SUPER", "設定報名人數上限 8") == "✅ 報名人數上限 8 人"
    assert main.get_signup_limit(GROUP) == 8
    assert dm("U_SUPER", "設定單價 80").startswith("✅ 群組單價 80 元")
    assert main.get_price(GROUP) == 80
    assert dm("U_SUPER", "設定單次上限 5") == "✅ 單次最多 +5"
    assert say("U_C", "+6") == "⚠️ 單次最多 +5 次"
    reply = dm("U_SUPER", "設定社團公告\n第一行\n第二行")
    assert reply == "✅ 「群組G_TEST」的社團公告已更新\n<NEXT>\n📢 社團公告\n\n第一行\n第二行"
    assert say("U_C", "社團公告") == "📢 社團公告\n\n第一行\n第二行"
    assert dm("U_SUPER", "刪除社團公告") == "✅ 已刪除社團公告"
    assert dm("U_A", "設定單價 1") == ""  # 只有你能用


# ── 管理員權限 ────────────────────────────────────────────────────

def test_non_admin_cannot_use_admin_commands(say):
    say("U_A", "打球+1")
    for command in ("設定單價 10", "已繳 我", "年繳加入 我", "會員全部移除", "活動結束"):
        assert say("U_A", command) == "", command
    assert say("U_A", "設定管理員", mentions=["U_B"]) == ""
    assert main.get_price(GROUP) == 60


def test_only_one_admin_per_club(say):
    assert say("U_SUPER", "設定管理員", mentions=["U_A"]) == "✅ Alice 是「群組G_TEST」的管理員"
    assert say("U_A", "設定單價 70").startswith("✅ 單價已設定為 70 元")
    assert say("U_A", "設定管理員", mentions=["U_B"]) == "✅ 管理員已交接給 Bobby（Alice 卸任）"
    assert say("U_A", "設定單價 10") == ""
    names = say("U_C", "管理員名單")
    assert names == "👑 管理員名單：\n  社長Willie（超級管理員）\n  Bobby（管理員）"
    for old in ("管理員加入", "管理員移除"):  # 舊指令只提示，不會誤動
        assert "只有一位管理員" in say("U_B", old, mentions=["U_A"])
        assert say("U_A", old, mentions=["U_A"]) == ""
    assert main.get_leader(GROUP) == "U_B"


def _seed_old_admins(rows):
    with main.db_cursor() as cur:
        cur.execute("DELETE FROM config WHERE key IN ('admins_merged', 'club_leader')")
        for gid, uid in rows:
            cur.execute("INSERT INTO group_admins (group_id, user_id, name) VALUES (%s, %s, 'x')",
                        (gid, uid))


def test_old_admins_are_merged_once(say):
    _seed_old_admins([("G1", "U_A"), ("G1", "U_SUPER"), ("G2", "U_A"), ("G2", "U_B"), ("G3", "U_C")])
    main.set_leader("G3", "U_D")
    main._schema_ready = False
    assert main.init_tables()
    assert main.get_leader("G1") == "U_A"  # 只有一位：直接擔任
    assert main.get_leader("G2") is None  # 好幾位：不自動選
    assert main.get_leader("G3") == "U_D"  # 已經有團長：照舊
    main.remove_leader("G1")
    main._schema_ready = False
    assert main.init_tables()
    assert main.get_leader("G1") is None  # 取消後，重新啟動不會又冒出來


def test_group_admin_is_per_group(say):
    say("U_SUPER", "設定管理員", mentions=["U_A"])
    assert say("U_A", "設定單價 70", group_id="G_OTHER") == ""


def test_high_risk_commands_super_only(say):
    say("U_SUPER", "設定管理員", mentions=["U_A"])
    say("U_B", "打球+1")
    for command in ("全部帳單", "退出群組", "取消管理員"):
        assert say("U_A", command) == "", command
    assert balance("U_B") == (1, 60)


# ── 二次確認 ──────────────────────────────────────────────────────

def test_reset_all_removed(say):
    say("U_B", "打球+1")
    assert say("U_SUPER", "重置全部") == ""  # 已經拿掉
    assert say("U_SUPER", "確認") == ""
    assert balance("U_B") == (1, 60)


def test_confirmation_only_by_requester_and_once(say):
    say("U_SUPER", "設定管理員", mentions=["U_A"])
    say("U_SUPER", "年繳加入", mentions=["U_C"])
    assert say("U_SUPER", "會員全部移除").startswith("⚠️ 確定要「會員全部移除」嗎？")
    assert say("U_A", "確認") == ""  # 別人回確認無效
    assert main.get_membership("U_C", GROUP) is not None
    assert say("U_SUPER", "確認") == "✅ 已移除全部 1 位會員"
    assert say("U_SUPER", "確認") == ""  # 只能用一次


def test_confirmation_expires(say, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動取消")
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
    say("U_SUPER", "設定管理員", mentions=["U_A"])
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
    assert say("U_SUPER", "設定管理員").startswith("❌ 請使用「設定管理員 @人」")
    assert "已是超級管理員" in say("U_SUPER", "設定管理員", mentions=["U_SUPER"])


def test_empty_states(say):
    assert say("U_SUPER", "全部帳單") == "✅ 目前無欠款"
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_A", "打球+1")
    assert "目前無人報名" in say("U_A", "-1")
    assert say("U_A", "-1") == "請先「+1」報名"
