"""社團經費：已繳、會費自動入帳，活動結束扣場地費，收入支出、盈虧、帳務群組。"""
import main
from tests.conftest import GROUP
from tests.helpers import balance


def setup_finance(dm):
    assert "晴天：場地費 1040、零打 200、會員免費" in dm(
        "U_SUPER", "設定場地 晴天 場地費1040 零打200")
    assert "平價：場地費 160、零打 120、只收零打" in dm(
        "U_SUPER", "設定場地 平價 場地費160 零打120 只收零打")
    assert dm("U_SUPER", "設定會費 年繳 7000").startswith("✅ 年繳會費 7,000 元")


def test_venue_pricing_and_members(say, dm):
    say("U_A", "打球+1")  # 讓機器人認得這個群組
    say("U_SUPER", "活動結束")
    setup_finance(dm)
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    opened = say("U_B", "打球+1 平價")
    assert opened.startswith("🏸 開團囉！（平價）")
    assert "Alice" not in opened  # 只收零打的場地，會員不會自動上名單
    assert balance("U_B") == (1, 120)
    say("U_SUPER", "活動結束")
    opened = say("U_B", "打球+1 晴天")
    assert "（晴天）" in opened and "[年繳]" in opened
    assert balance("U_B") == (2, 320)
    say("U_SUPER", "活動結束")
    assert "（晴天）" in say("U_C", "打球+1")  # 沒指定就沿用上次的場地


def test_unknown_venue(say, dm):
    say("U_A", "打球+1")
    say("U_SUPER", "活動結束")
    setup_finance(dm)
    assert say("U_B", "打球+1 火星") == "找不到場地「火星」，目前有：平價、晴天"
    assert not main.is_event_active(GROUP)


def test_fund_auto_entries(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    setup_finance(dm)
    assert dm("U_SUPER", "設定經費 10000") == "✅ 社團經費設為 10,000 元（調整 +10,000，不算收支）"
    say("U_SUPER", "年繳加入", mentions=["U_A"])  # 會費 +7000
    assert main.fund_balance(GROUP) == 17000
    say("U_B", "打球+1 晴天")
    say("U_C", "+1")
    assert main.fund_balance(GROUP) == 17000  # 報名不算，已繳才算
    say("U_SUPER", "活動結束")  # 扣場地費 1040
    assert main.fund_balance(GROUP) == 15960
    reply = say("U_SUPER", "已繳", mentions=["U_B", "U_C"])
    assert "💰 收到 460 元，已記入社團經費" in reply  # Bobby 200、Carol 60+200
    assert say("U_SUPER", "已繳", mentions=["U_B"]).endswith("（目前 0 次）")  # 沒欠錢不記
    fund = dm("U_SUPER", "經費")
    assert fund.startswith("💰 群組G_TEST｜社團經費\n餘額 16,420 元\n\n03/10\n")
    assert "  －1,040　場地費 晴天　#" in fund  # 同一天不重複寫日期
    assert "  ＋7,000　會費 年繳 Alice　#" in fund
    assert "  ＋200　零打 Bobby　#" in fund
    assert "  設定經費為 10,000　#" in fund
    assert fund.count("03/10") == 1 and fund.endswith("刪除記錯的：打「刪除紀錄 編號」")


def test_cancel_does_not_charge_court_fee(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    setup_finance(dm)
    say("U_B", "打球+1 晴天")
    say("U_SUPER", "活動取消")
    say("U_SUPER", "確認")
    assert main.fund_balance(GROUP) == 0


def test_settling_previous_event_charges_court_fee(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    setup_finance(dm)
    say("U_B", "打球+1 平價")
    clock.advance(minutes=5)
    assert "確認" in say("U_SUPER", "打球+1 晴天")
    say("U_SUPER", "確認")  # 先結算上一場再開新的
    assert main.fund_balance(GROUP) == -160  # 可以是負的


def test_manual_entries_and_delete(say, dm):
    say("U_B", "打球+1")
    reply = dm("U_SUPER", "收入 35000 補助 市府")
    assert reply.startswith("✅ #") and "收入 35,000 元（補助 市府）" in reply
    assert reply.endswith("💰 社團經費：35,000 元")
    reply = dm("U_SUPER", "支出 900 買球")
    entry = reply.split("#")[1].split()[0]
    assert "支出 900 元（買球）" in reply and reply.endswith("34,100 元")
    assert dm("U_SUPER", f"刪除紀錄 {entry}") == "✅ 已刪除 03/10 -900 買球\n💰 社團經費：35,000 元"
    assert dm("U_SUPER", f"刪除紀錄 {entry}") == "找不到這筆紀錄，先打「經費」看編號"
    assert "支出 300 元（其他支出）" in dm("U_SUPER", "支出 300")
    assert dm("U_SUPER", "收入 abc").startswith("❌ 格式")
    assert dm("U_SUPER", "支出 0 水") == "❌ 金額要大於 0"


def test_set_fund_is_not_income(say, dm):
    say("U_B", "打球+1")
    dm("U_SUPER", "設定經費 5000")
    dm("U_SUPER", "收入 1000 補助")
    assert dm("U_SUPER", "設定經費 5500") == "✅ 社團經費設為 5,500 元（調整 -500，不算收支）"
    assert dm("U_SUPER", "設定經費 5500") == "✅ 社團經費設為 5,500 元"
    assert dm("U_SUPER", "設定經費 -200").startswith("✅ 社團經費設為 -200 元")
    report = dm("U_SUPER", "盈虧")
    assert "收入 1,000\n  ＋1,000　補助" in report and "調整" not in report


def test_yearly_report(say, dm, clock):
    clock.set(2026, 2, 20)
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    setup_finance(dm)
    dm("U_SUPER", "設定經費 10000")
    dm("U_SUPER", "收入 35000 補助")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    clock.set(2026, 3, 3)
    say("U_B", "打球+1 晴天")
    say("U_SUPER", "活動結束")
    say("U_SUPER", "已繳", mentions=["U_B"])
    dm("U_SUPER", "支出 900 買球")
    dm("U_SUPER", "支出 900 買球")
    clock.set(2025, 12, 1)
    dm("U_SUPER", "收入 999 去年")  # 去年的不算
    clock.set(2026, 3, 4)
    report = dm("U_SUPER", "盈虧")
    assert report == (
        "📊 群組G_TEST｜2026 年盈虧\n"
        "賺 39,360 元 ✅\n\n"
        "收入 42,200\n"
        "  ＋35,000　補助\n"
        "  ＋7,000　會費\n"
        "  ＋200　零打\n"
        "支出 2,840\n"
        "  －1,800　買球（2 筆）\n"
        "  －1,040　場地費\n\n"
        "每月\n"
        "  2 月　＋42,000\n"
        "  3 月　－2,640\n\n"
        "目前社團經費 50,359 元"
    )
    assert dm("U_SUPER", "今年盈虧") == report
    march = dm("U_SUPER", "盈虧 2026/3")
    assert "2026 年 3 月盈虧" in march and "賠 2,640 元 ❌" in march and "每月" not in march
    assert "收入 999" in dm("U_SUPER", "盈虧統計 2025")
    assert dm("U_SUPER", "盈虧 2026/13") == "❌ 月份要在 1～12 之間"


def test_removed_commands(say, dm):
    say("U_B", "打球+1")
    for text in ("用球 8", "設定球價 900/12", "本場盈虧", "場地費 900"):
        assert dm("U_SUPER", text).startswith("這個指令已經拿掉了")


def test_finance_private_only_for_owners(say, dm):
    say("U_B", "打球+1")
    assert say("U_SUPER", "經費") == ""  # 球友群組裡不回應
    assert say("U_SUPER", "盈虧") == ""
    assert dm("U_A", "經費") == ""
    say("U_SUPER", "設定管理員", mentions=["U_A"])
    assert dm("U_A", "盈虧").startswith("📊")  # 社團管理員可以
    assert "💰 社團經費（私訊）" in dm("U_SUPER", "幫助")


FIN = "G_FIN"


def test_finance_group(say, dm, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    say("U_SUPER", "設定管理員", mentions=["U_A"])
    assert say("U_B", "設定帳務群組", group_id=FIN) == ""  # 一般人不行
    reply = say("U_A", "設定帳務群組", group_id=FIN)
    assert reply.startswith("✅ 這個群組是「群組G_TEST」的帳務群組")
    assert say("U_A", "設定經費 3000", group_id=FIN).startswith("✅ 社團經費設為 3,000 元")
    assert say("U_SUPER", "收入 500 贊助", group_id=FIN).endswith("3,500 元")
    assert say("U_C", "經費", group_id=FIN).startswith("💰 群組G_TEST｜社團經費\n餘額 3,500 元")  # 都能看
    assert say("U_C", "支出 100 水", group_id=FIN) == "⚠️ 只有管理員可以記帳或改設定"
    assert "💰 社團經費（帳務群組）" in say("U_C", "幫助", group_id=FIN)
    assert "管理群組" not in say("U_C", "幫助", group_id=FIN)
    assert "群組G_FIN" not in dm("U_SUPER", "管理群組")  # 帳務群組不會被當成社團
    assert say("U_C", "取消帳務群組", group_id=FIN) == ""
    assert say("U_A", "取消帳務群組", group_id=FIN) == "✅ 這個群組不再是帳務群組"
    assert say("U_C", "經費", group_id=FIN) == ""


def test_linked_group_cannot_be_finance_group(say, dm, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    say("U_SUPER", "綁定社團 2", group_id="G_TEMP")
    assert say("U_SUPER", "設定帳務群組", group_id="G_TEMP").startswith("⚠️")


def test_input_errors(say, dm):
    say("U_B", "打球+1")
    assert dm("U_SUPER", "設定會費 月繳 100").startswith("❌ 格式")
    assert dm("U_SUPER", "設定經費 abc").startswith("❌ 格式")
    assert dm("U_SUPER", "刪除紀錄 abc") == "找不到這筆紀錄，先打「經費」看編號"
    assert dm("U_SUPER", "刪除場地 火星") == "找不到場地「火星」"


def test_managed_group_switch(say, dm, clock):
    say("U_B", "打球+1")
    clock.advance(minutes=5)
    say("U_B", "打球+1", group_id="G_OTHER")  # 第一次先提醒綁定
    say("U_B", "打球+1", group_id="G_OTHER")
    listing = dm("U_SUPER", "管理群組")
    assert "群組G_OTHER（目前）" in listing  # 預設是最近開團的群組
    number = [line for line in listing.split("\n") if "群組G_TEST" in line][0].strip()[0]
    assert dm("U_SUPER", f"管理群組 {number}") == "✅ 之後私訊的指令都是管理「群組G_TEST」"
    assert main.managed_group("U_SUPER") == GROUP


def test_open_requires_venue_name_when_last_one_unknown(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    setup_finance(dm)
    clock.advance(minutes=5)
    # 有場地但從沒指定過：請寫上場地名稱
    assert say("U_B", "打球+1") == "📍 請寫上場地名稱開團：打球+1 平價／打球+1 晴天"
    assert not main.is_event_active(GROUP)
    say("U_B", "打球+1 晴天")
    say("U_SUPER", "活動結束")
    reply = dm("U_SUPER", "刪除場地 晴天")
    assert reply.startswith("✅ 已刪除場地「晴天」\n📍 這是上次開團用的場地，下次開團記得寫上場地名稱")
    assert dm("U_SUPER", "刪除場地 平價") == "✅ 已刪除場地「平價」"  # 不是上次的場地，不提醒
    clock.advance(minutes=5)
    assert say("U_B", "打球+1").startswith("🏸 開團囉！")  # 沒有任何場地：照舊直接開團


def test_private_replies_name_the_club(say, dm, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    say("U_B", "打球+1", group_id="G_OTHER")
    say("U_B", "打球+1", group_id="G_OTHER")
    assert dm("U_SUPER", "收入 100 贊助", raw=True).startswith("［群組G_OTHER］✅ #")
    assert dm("U_SUPER", "設定單價 80", raw=True).startswith("［群組G_OTHER］✅")
    assert dm("U_SUPER", "經費", raw=True).startswith("💰 群組G_OTHER")  # 本來就有名稱
    assert say("U_SUPER", "收入 100 贊助", group_id=FIN) == ""  # 不是帳務群組
    say("U_SUPER", "設定帳務群組 2", group_id=FIN)
    assert say("U_SUPER", "收入 100 贊助", group_id=FIN).startswith("✅ #")  # 帳務群組不用標
    # 後面的回覆不會殘留標示
    assert not dm("U_SUPER", "經費", raw=True).startswith("［")


def test_end_without_venue_warns(say, dm, clock):
    say("U_B", "打球+1")
    assert say("U_SUPER", "活動結束") == "✅ 活動已結束"  # 社團沒有設場地：不提醒
    dm("U_SUPER", "設定場地 晴天 場地費1040 零打200")
    clock.advance(minutes=5)
    say("U_B", "打球+1 晴天")
    dm("U_SUPER", "刪除場地 晴天")
    dm("U_SUPER", "設定場地 平價 場地費160 零打120")
    reply = say("U_SUPER", "活動結束")
    assert reply.startswith("✅ 活動已結束\n⚠️ 這場沒有指定場地，沒有扣場地費")
    dm("U_SUPER", "設定場地 免費場 場地費0 零打50")
    clock.advance(minutes=5)
    say("U_B", "打球+1 免費場")
    assert say("U_SUPER", "活動結束") == "✅ 活動已結束"  # 場地費 0 本來就不用扣


def test_delete_paid_entry_restores_balance(say, dm, clock):
    say("U_C", "打球+1")
    say("U_C", "+1")
    say("U_SUPER", "活動結束")
    assert balance("U_C") == (2, 120)
    say("U_SUPER", "已繳", mentions=["U_C"])
    entry = dm("U_SUPER", "經費").split("#")[1].split()[0]
    say("U_C", "打球+1")  # 之後又打了一場
    reply = dm("U_SUPER", f"刪除紀錄 {entry}")
    assert "↩️ 已恢復 Carol 的帳目（2 次、120 元）" in reply
    assert reply.endswith("💰 社團經費：0 元")
    assert balance("U_C") == (3, 180)
    entry = dm("U_SUPER", "收入 100 贊助").split("#")[1].split()[0]
    assert "恢復" not in dm("U_SUPER", f"刪除紀錄 {entry}")


def test_member_removed_same_day_reverts_fee(say, dm, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    dm("U_SUPER", "設定會費 年繳 7000")
    say("U_SUPER", "年繳加入", mentions=["U_A", "U_D"])
    assert main.fund_balance(GROUP) == 14000
    reply = say("U_SUPER", "會員移除", mentions=["U_A"])
    assert reply == "✅ 已將 Alice 移出會員\n↩️ 今天記的會費 7,000 元已從社團經費扣回（視為加錯）"
    assert main.fund_balance(GROUP) == 7000
    clock.advance(days=1)
    assert say("U_SUPER", "會員移除", mentions=["U_D"]) == "✅ 已將 David 移出會員"  # 隔天就不退
    assert main.fund_balance(GROUP) == 7000


def test_fund_message_layout(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    setup_finance(dm)
    dm("U_SUPER", "設定經費 1000")
    say("U_B", "打球+1 晴天")
    clock.advance(days=1)
    say("U_SUPER", "活動結束")  # 隔天才結束：備註保留活動日期
    dm("U_SUPER", "設定經費 500")
    fund = dm("U_SUPER", "經費")
    lines = fund.split("\n")
    assert lines[:4] == ["💰 群組G_TEST｜社團經費", "餘額 500 元", "", "03/11"]
    assert lines[4].startswith("  設定經費為 500　#")
    assert lines[5].startswith("  －1,040　場地費 03/10 晴天　#")
    assert lines[6:8] == ["", "03/10"]
    assert lines[8].startswith("  設定經費為 1,000　#")


def test_fund_message_empty(say, dm):
    say("U_B", "打球+1")
    assert dm("U_SUPER", "經費") == "💰 群組G_TEST｜社團經費\n餘額 0 元\n\n還沒有任何紀錄，先打「設定經費 目前金額」"


def test_removed_club_is_not_managed_anymore(say, dm, clock, line):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    say("U_B", "打球+1", group_id="G_OTHER")
    say("U_B", "打球+1", group_id="G_OTHER")
    say("U_SUPER", "活動結束", group_id="G_OTHER")
    say("U_SUPER", "設定帳務群組 1", group_id=FIN)  # G_OTHER
    dm("U_SUPER", "管理群組 1")
    assert "群組G_OTHER（目前）" in dm("U_SUPER", "管理群組")
    say("U_SUPER", "退出群組", group_id="G_OTHER")
    say("U_SUPER", "確認", group_id="G_OTHER")
    listing = dm("U_SUPER", "管理群組")
    assert "G_OTHER" not in listing and "群組G_TEST（目前）" in listing
    assert dm("U_SUPER", "經費").startswith("💰 群組G_TEST｜")
    assert say("U_SUPER", "經費", group_id=FIN) == ""  # 帳務群組的連結也拿掉了


def test_unknown_group_label(line):
    line.api.get_group_summary.side_effect = Exception("left")
    assert main._group_label("C1234567890abcd") == "未知群組…abcd"


def test_stale_managed_group_is_ignored(say, dm):
    say("U_B", "打球+1")
    main.set_managed_group("U_SUPER", "C_GONE")  # 例如機器人被踢出、資料沒清
    assert dm("U_SUPER", "經費").startswith("💰 群組G_TEST｜")


def test_amount_formats(say, dm):
    say("U_B", "打球+1")
    assert "支出 1,000 元（買球）" in dm("U_SUPER", "支出 1,000 買球")
    assert "收入 1,234,567 元（補助）" in dm("U_SUPER", "收入 1，234，567 補助")
    assert "收入 500 元（贊助）" in dm("U_SUPER", "收入 500元 贊助")
    before = main.fund_balance(GROUP)
    for text in ("收入 1.5萬 補助", "收入 3萬 補助", "支出 1,00 水"):
        assert dm("U_SUPER", text).startswith("❌ 格式"), text
    assert dm("U_SUPER", "支出 99999999999 x").startswith("❌ 金額太大")
    assert dm("U_SUPER", "設定經費 99999999999").startswith("❌ 金額太大")
    assert main.fund_balance(GROUP) == before
    assert dm("U_SUPER", "設定經費 12,000").startswith("✅ 社團經費設為 12,000 元")
    dm("U_SUPER", "設定場地 晴天 場地費1,040 零打200")
    assert main.get_venues(GROUP)[0].court_fee == 1040


def test_delete_entry_before_calibration_keeps_balance(say, dm):
    say("U_B", "打球+1")
    dm("U_SUPER", "設定經費 1000")
    entry = dm("U_SUPER", "支出 300 水").split("#")[1].split()[0]
    dm("U_SUPER", "設定經費 2000")
    reply = dm("U_SUPER", f"刪除紀錄 {entry}")
    assert reply.endswith("💰 社團經費：2,000 元（之後設定過經費，餘額以那次為準）")
    fund = dm("U_SUPER", "經費")
    assert "設定經費為 2,000" in fund and "設定經費為 1,000" in fund


def test_club_group_cannot_become_finance_group(say, dm, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    say("U_B", "打球+1", group_id="G_OTHER")
    say("U_B", "打球+1", group_id="G_OTHER")
    assert "本身就是社團" in say("U_SUPER", "設定帳務群組")
    assert main.finance_club_of(GROUP) is None
    assert "群組G_TEST" in dm("U_SUPER", "管理群組")


def test_finance_group_rejects_club_commands(say, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    say("U_SUPER", "設定帳務群組 2", group_id=FIN)
    for text in ("已繳", "季繳加入", "設定管理員"):
        reply = say("U_SUPER", text, mentions=["U_B"], group_id=FIN)
        assert reply == "⚠️ 這是帳務群組，這個指令請到「群組G_TEST」群組裡打", text
    assert balance("U_B") == (1, 60)
    assert main.led_clubs("U_B") == []
    assert "帳務群組" in say("U_SUPER", "打球+1", group_id=FIN)
    assert "帳務群組" in say("U_SUPER", "綁定社團", group_id=FIN)
    assert main.club_of(FIN) == FIN


def test_bad_venue_does_not_end_previous_event(say, dm, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    dm("U_SUPER", "設定場地 晴天 場地費1000 零打200")
    say("U_B", "打球+1 晴天")
    clock.advance(minutes=5)
    assert say("U_SUPER", "打球+1 晴大").startswith("找不到場地「晴大」")
    assert say("U_SUPER", "確認") == ""
    assert main.is_event_active(GROUP) and main.fund_balance(GROUP) == 0


def test_bot_removed_from_group_then_back(say, dm, clock, line):
    from types import SimpleNamespace as NS
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    say("U_B", "打球+1", group_id="G_OTHER")
    say("U_B", "打球+1", group_id="G_OTHER")
    main.set_managed_group("U_SUPER", "G_OTHER")
    event = NS(source=NS(type="group", group_id="G_OTHER"), reply_token="r")
    main.handle_leave(event)
    assert "G_OTHER" not in dm("U_SUPER", "管理群組")
    assert dm("U_SUPER", "經費").startswith("💰 群組G_TEST｜")
    main.handle_join(event)  # 重新加入：資料還在
    assert "群組G_OTHER（目前）" in dm("U_SUPER", "管理群組")


def test_open_without_space_before_venue(say, dm, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    dm("U_SUPER", "設定場地 光武 場地費0 零打0")
    assert say("U_B", "打球+1晴天") == "找不到場地「晴天」，目前有：光武"
    for text in ("打球+10", "打球+1+1", "打球+2"):
        assert say("U_B", text) == "", text
    assert not main.is_event_active(GROUP)
    assert say("U_B", "打球+1光武").startswith("🏸 開團囉！（光武）")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    assert say("U_B", "打球+光武").startswith("🏸 開團囉！（光武）")


def test_venue_commands_in_club_group_give_hint(say):
    say("U_B", "打球+1")
    for text in ("設定場地 光武 場地費0 零打0", "場地列表", "設定會費 季繳 100", "設定經費 1"):
        assert "帳務群組或私訊" in say("U_SUPER", text), text
        assert say("U_B", text) == "", text
    assert main.get_venues(GROUP) == []


def test_choose_club_for_finance_group(say, dm, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    main.set_managed_group("U_SUPER", GROUP)  # 私訊選了哪個都不影響
    menu = ("  1. 群組G_OTHER\n  2. 群組G_TEST\n"
            "請打「設定帳務群組 編號」，例如「設定帳務群組 1」")
    assert say("U_SUPER", "設定帳務群組", group_id=FIN) == "要用哪個社團？\n" + menu
    assert main.finance_club_of(FIN) is None  # 還沒選就不綁
    assert say("U_SUPER", "設定帳務群組 9", group_id=FIN) == "沒有這個編號\n" + menu
    clock.advance(minutes=5)
    say("U_B", "哈囉", group_id="G_OTHER")  # 中間有人講話，編號不會變
    assert "群組G_OTHER" in say("U_SUPER", "設定帳務群組1", group_id=FIN)
    assert "群組G_TEST" in say("U_SUPER", "設定帳務群組 2", group_id=FIN)  # 選錯可以直接改
    assert main.finance_club_of(FIN) == GROUP
    say("U_SUPER", "設定管理員", mentions=["U_A"])
    assert "群組G_TEST" in say("U_A", "設定帳務群組", group_id="G_FIN2")  # 只有一個社團：直接綁
    assert say("U_A", "設定帳務群組 2", group_id="G_FIN3").startswith("沒有這個編號\n  1. 群組G_TEST")
