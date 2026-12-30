"""臨時群組綁定到社團：共用設定、帳目、會員、出席與盈虧。"""
import main
from tests.conftest import GROUP
from tests.helpers import balance

TEMP = "G_TEMP"


def setup_club(say, dm, clock):
    say("U_C", "打球+1")  # 主群組先有資料
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    dm("U_SUPER", "設定場地 晴天 場地費1040 零打200")
    dm("U_SUPER", "設定場地 華夏金城 場地費160 零打120 只收零打")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_SUPER", "設定管理員", mentions=["U_D"])
    clock.advance(minutes=5)


def bind(say):
    menu = say("U_SUPER", "綁定社團", group_id=TEMP)
    assert "2. 群組G_TEST" in menu and main.club_of(TEMP) == TEMP
    reply = say("U_SUPER", "綁定社團 2", group_id=TEMP)
    assert reply.startswith("✅ 這個群組已綁定到「群組G_TEST」")


def test_unlinked_group_warns_once(say, dm, clock):
    setup_club(say, dm, clock)
    warning = say("U_B", "打球+1 華夏金城", group_id=TEMP)
    assert warning.startswith("⚠️ 這個群組還沒綁定社團")
    assert not main.is_event_active(TEMP)


def test_temp_group_shares_settings_and_bills(say, dm, clock):
    setup_club(say, dm, clock)
    bind(say)
    opened = say("U_B", "打球+1 華夏金城", group_id=TEMP)
    assert opened.startswith("🏸 開團囉！（華夏金城）")
    assert balance("U_B") == (1, 120)  # 用社團的場地價格、帳記在社團
    say("U_E", "+1", group_id=TEMP)
    assert "Emily: 1次 / 120元" in say("U_C", "群組帳單")  # 主群組看得到
    assert "Bobby: 1次 / 120元" in say("U_C", "群組帳單", group_id=TEMP)
    assert say("U_B", "查帳") == say("U_B", "查帳", group_id=TEMP)


def test_concurrent_events_and_separate_lists(say, dm, clock):
    setup_club(say, dm, clock)
    bind(say)
    say("U_B", "打球+1 華夏金城", group_id=TEMP)
    clock.advance(minutes=1)
    main_open = say("U_C", "打球+1 晴天")  # 主群組同時開另一場
    assert main_open.startswith("🏸 開團囉！（晴天）") and "Alice [年繳]" in main_open
    temp_list = say("U_B", "名單", group_id=TEMP)
    assert "Bobby" in temp_list and "Carol" not in temp_list and "Alice" not in temp_list
    assert "Carol" in say("U_C", "名單") and "Bobby" not in say("U_C", "名單")
    say("U_D", "活動結束", group_id=TEMP)  # 管理員共用；只結束臨時群組那場
    assert not main.is_event_active(GROUP, TEMP)
    assert main.is_event_active(GROUP)


def test_temp_group_never_auto_lists_members(say, dm, clock):
    setup_club(say, dm, clock)
    bind(say)
    opened = say("U_B", "打球+1 晴天", group_id=TEMP)
    assert "Alice" not in opened and "會員已自動列入" not in opened
    say("U_A", "+1", group_id=TEMP)  # 會員自己 +1：晴天會員免費
    assert balance("U_A") == (1, 0)


def test_finance_and_attendance_merged(say, dm, clock):
    setup_club(say, dm, clock)
    bind(say)
    say("U_B", "打球+1 華夏金城", group_id=TEMP)
    say("U_SUPER", "活動結束", group_id=TEMP)
    clock.advance(minutes=5)
    say("U_C", "打球+1 晴天")
    say("U_SUPER", "活動結束")
    report = dm("U_SUPER", "盈虧")
    assert "－1,200　場地費（2 筆）" in report  # 臨時群組那場 160 + 主群組 1040，都扣社團經費
    ranking = say("U_C", "出席統計", group_id=TEMP)
    assert "Bobby 1 場" in ranking and "Carol 2 場" in ranking  # 兩個群組合在一起
    status = say("U_SUPER", "狀態")
    assert "華夏金城｜本月 1 場" in status


def test_status_shows_temp_group_event(say, dm, clock):
    setup_club(say, dm, clock)
    bind(say)
    say("U_B", "打球+1 華夏金城", group_id=TEMP)
    assert "華夏金城 🟢 進行中（1 人・群組G_TEMP）" in say("U_SUPER", "狀態")
    assert "🟢 進行中（群組G_TEMP）" in say("U_SUPER", "華夏金城")


def test_cancel_in_temp_group_only_affects_it(say, dm, clock):
    setup_club(say, dm, clock)
    bind(say)
    say("U_B", "打球+1 華夏金城", group_id=TEMP)
    clock.advance(minutes=1)
    say("U_C", "打球+1 晴天")
    say("U_SUPER", "活動取消", group_id=TEMP)
    assert say("U_SUPER", "確認") == ""  # 在主群組回確認無效
    assert say("U_SUPER", "確認", group_id=TEMP).startswith("❌ 本場活動取消")
    assert balance("U_B") == (0, 0)
    assert main.is_event_active(GROUP)


def test_leave_temp_group_keeps_club_data(say, dm, clock, line):
    setup_club(say, dm, clock)
    bind(say)
    say("U_B", "打球+1 華夏金城", group_id=TEMP)
    say("U_SUPER", "活動結束", group_id=TEMP)
    prompt = say("U_SUPER", "退出群組", group_id=TEMP)
    assert "會解除綁定" in prompt and "帳目與紀錄都會保留" in prompt
    assert say("U_SUPER", "確認", group_id=TEMP) == "👋 即將離開這個群組，社團的帳目與紀錄都會保留"
    line.api.leave_group.assert_called_once_with(TEMP)
    assert balance("U_B") == (1, 120)
    assert main.club_of(TEMP) == TEMP


def test_unlink_and_rules(say, dm, clock):
    setup_club(say, dm, clock)
    assert say("U_B", "綁定社團", group_id=TEMP) == ""  # 只有你能綁
    bind(say)
    assert say("U_SUPER", "解除綁定", group_id=TEMP).startswith("✅ 已解除綁定")
    assert say("U_SUPER", "解除綁定", group_id=TEMP) == "這個群組沒有綁定任何社團"
    say("U_B", "打球+1", group_id=TEMP)  # 沒綁定、自己開一場（第一次先提醒）
    say("U_B", "打球+1", group_id=TEMP)
    say("U_SUPER", "活動結束", group_id=TEMP)
    assert say("U_SUPER", "綁定社團", group_id=TEMP).startswith("⚠️ 這個群組已經有自己的帳目")


def test_main_group_cannot_be_bound_away(say, dm, clock):
    setup_club(say, dm, clock)
    say("U_B", "打球+1", group_id="G_OTHER")
    say("U_B", "打球+1", group_id="G_OTHER")
    say("U_SUPER", "活動結束", group_id="G_OTHER")
    assert say("U_SUPER", "綁定社團").startswith("⚠️ 這個群組已經有自己的帳目或紀錄")
    assert main.club_of(GROUP) == GROUP


def test_welcome_uses_club_announcement(db, line, say):
    say("U_SUPER", "設定社團公告\n社團公告內容")
    main.link_group(TEMP, GROUP, "U_SUPER")
    from tests.test_announcement import _member_joined
    from tests.test_infra import _signed_webhook
    from fastapi.testclient import TestClient
    event = _member_joined(["U_NEW"], "JT")
    event["source"]["groupId"] = TEMP
    with TestClient(main.app) as client:
        body, sig = _signed_webhook([event])
        client.post("/callback", content=body, headers={"X-Line-Signature": sig})
    assert "社團公告內容" in line.replies[-1]


def test_managed_group_list_excludes_temp_groups(say, dm, clock):
    setup_club(say, dm, clock)
    bind(say)
    say("U_B", "打球+1 華夏金城", group_id=TEMP)
    listing = dm("U_SUPER", "管理群組")
    assert "群組G_TEST" in listing and "G_TEMP" not in listing
    assert main.managed_group("U_SUPER") == GROUP


def test_clear_all_from_temp_group_clears_club(say, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    say("U_SUPER", "綁定社團 2", group_id="G_TEMP")
    assert "共 1 人、60 元" in say("U_SUPER", "全部清零", group_id="G_TEMP")
    assert say("U_SUPER", "確認", group_id="G_TEMP").startswith("✅ 已把 1 人")
    assert balance("U_B") == (0, 0)


def test_confirm_new_event_in_temp_group(say, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    say("U_SUPER", "綁定社團 2", group_id="G_TEMP")
    clock.advance(minutes=5)
    say("U_B", "打球+1", group_id="G_TEMP")
    clock.advance(minutes=5)
    assert "確認" in say("U_SUPER", "打球+1", group_id="G_TEMP")
    assert say("U_SUPER", "確認") == ""  # 在主群組回確認無效
    assert say("U_SUPER", "確認", group_id="G_TEMP").startswith("🏸 開團囉")
