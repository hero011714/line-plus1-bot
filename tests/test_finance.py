"""盈虧：場地、用球、會費、補助分攤、私訊報表。"""
import main
from tests.conftest import GROUP
from tests.helpers import balance


def setup_finance(dm):
    assert dm("U_SUPER", "設定球價 900/12") == "✅ 球價每顆 75 元（之後開的場次適用）"
    assert "晴天：場地費 1040、零打 200、補助 35000／年（52 場，每場 673）、會員免費" in dm(
        "U_SUPER", "設定場地 晴天 場地費1040 零打200 補助35000")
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


def test_session_report(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    clock.advance(minutes=5)
    setup_finance(dm)
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_B", "打球+1 晴天")
    say("U_C", "+1")
    report = dm("U_SUPER", "用球 8")
    assert report == (
        "📊 03/10（二） 晴天 盈虧（進行中）\n"
        "收入\n"
        "  零打 2 人次 × 200 = 400\n"
        "  會費分攤（會員 1 人）135\n"
        "  補助分攤 673\n"
        "支出\n"
        "  場地費 1,040\n"
        "  用球 8 顆 × 75 = 600\n"
        "──────────\n"
        "本場 -432 ❌\n"
        "要打平：再 3 位零打，或零打單價調到 416 元"
    )
    say("U_SUPER", "活動結束")
    assert "（進行中）" not in dm("U_SUPER", "本場盈虧")
    assert "本場 -432 ❌" in dm("U_SUPER", "本場盈虧")  # 結束後數字不變


def test_court_fee_override_and_missing_balls(say, dm):
    say("U_B", "打球+1")
    setup_finance(dm)
    report = dm("U_SUPER", "本場盈虧")
    assert "用球：還沒記，請打「用球 顆數」" in report
    assert "場地費 900" in dm("U_SUPER", "場地費 900")


def test_monthly_report(say, dm, clock):
    clock.set(2026, 2, 20)  # 設定用的場次放在 2 月，不影響 3 月報表
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    setup_finance(dm)
    say("U_SUPER", "年繳加入", mentions=["U_A"])  # 期間 1～12 月：每月 583
    clock.set(2026, 3, 3)
    say("U_B", "打球+1 晴天")
    say("U_C", "+1")
    dm("U_SUPER", "用球 6")
    say("U_SUPER", "活動結束")
    clock.set(2026, 3, 5)
    say("U_B", "打球+1 平價")
    for uid in ("U_C", "U_D", "U_E"):
        say(uid, "+1")
    dm("U_SUPER", "用球 4")
    say("U_SUPER", "活動結束")
    dm("U_SUPER", "支出 200 買水")
    dm("U_SUPER", "收入 500 贊助")
    report = dm("U_SUPER", "盈虧統計")
    # 收入：零打 400+480、會費 583、補助 673、其他 500；支出：場地 1200、球 750、其他 200
    assert "📊 2026 年 3 月盈虧（2 場）" in report
    assert "  零打 880" in report
    assert "  會費 583（依會員期間按月分攤）" in report
    assert "  補助 673（每場分攤）" in report
    assert "  其他收入 500" in report and "  合計 2,636" in report
    assert "  場地費 1,200" in report and "  球 750（10 顆，平均每場 5.0 顆）" in report
    assert "  其他支出 200" in report and "  合計 2,150" in report
    assert "盈虧 +486 ✅" in report
    assert "平價：1 場，平均每場 +20 ✅" in report  # 480 - 160 - 4 顆×75
    assert "照平均 4.0 人次零打，單價至少 115 元才打平（目前 120 元）" in report
    assert "03/03 晴天 3 人 球 6" in report


def test_member_fee_amortized_by_month(say, dm, clock):
    say("U_C", "打球+1")
    say("U_SUPER", "活動結束")
    dm("U_SUPER", "設定會費 季繳 2000")
    say("U_SUPER", "季繳加入", mentions=["U_A"])  # 3～5 月
    assert "會費 667" in dm("U_SUPER", "盈虧統計 2026/3")
    assert "會費 667" in dm("U_SUPER", "盈虧統計 2026/5")
    assert "會費 0" in dm("U_SUPER", "盈虧統計 2026/6")
    assert "會費 2,000" in dm("U_SUPER", "盈虧統計 2026")


def test_yearly_report_lists_months(say, dm, clock):
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    clock.set(2026, 4, 7)
    say("U_B", "打球+1")
    say("U_SUPER", "活動結束")
    report = dm("U_SUPER", "盈虧統計 2026")
    assert "📊 2026 年盈虧（2 場）" in report
    assert "  3 月 1 場" in report and "  4 月 1 場" in report


def test_cancelled_event_not_counted(say, dm):
    say("U_B", "打球+1")
    say("U_SUPER", "活動取消")
    say("U_SUPER", "確認")
    assert dm("U_SUPER", "本場盈虧") == "還沒有任何場次的紀錄"


def test_finance_is_private_and_super_only(say, dm):
    say("U_B", "打球+1")
    assert say("U_SUPER", "本場盈虧") == ""  # 群組裡不回應
    assert say("U_SUPER", "盈虧統計") == ""
    assert dm("U_A", "本場盈虧") == ""  # 其他人私訊也不回應
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    assert dm("U_A", "盈虧統計") == ""  # 群組管理員也不行
    assert "💰 盈虧指令" in dm("U_SUPER", "幫助")


def test_ball_price_snapshot(say, dm, clock):
    say("U_B", "打球+1")
    dm("U_SUPER", "設定球價 900/12")  # 最近一場還沒有球價，一併套用
    assert "用球 2 顆 × 75 = 150" in dm("U_SUPER", "用球 2")
    say("U_SUPER", "活動結束")
    dm("U_SUPER", "設定球價 1000/10")
    assert "× 75 = 150" in dm("U_SUPER", "本場盈虧")  # 舊場次不變
    clock.advance(minutes=5)
    say("U_B", "打球+1")
    assert "用球 2 顆 × 100 = 200" in dm("U_SUPER", "用球 2")


def test_managed_group_switch(say, dm, clock):
    say("U_B", "打球+1")
    clock.advance(minutes=5)
    say("U_B", "打球+1", group_id="G_OTHER")  # 第一次先提醒綁定
    say("U_B", "打球+1", group_id="G_OTHER")
    listing = dm("U_SUPER", "管理群組")
    assert "群組G_OTHER（目前）" in listing  # 預設是最近開團的群組
    number = [line for line in listing.split("\n") if "群組G_TEST" in line][0].strip()[0]
    assert dm("U_SUPER", f"管理群組 {number}") == "✅ 之後的盈虧指令都看「群組G_TEST」"
    assert main.managed_group("U_SUPER") == GROUP


def test_input_errors(say, dm):
    say("U_B", "打球+1")
    assert dm("U_SUPER", "用球 abc").startswith("❌ 格式：用球 8")
    assert dm("U_SUPER", "設定球價 abc").startswith("❌ 格式")
    assert dm("U_SUPER", "設定會費 月繳 100").startswith("❌ 格式")
    assert dm("U_SUPER", "盈虧統計 2026/13") == "❌ 月份要在 1～12 之間"
    assert dm("U_SUPER", "刪除場地 火星") == "找不到場地「火星」"


def test_event_opened_before_upgrade_still_finalized(say, dm):
    say("U_B", "打球+1")
    with main.db_cursor() as cur:  # 模擬升級前開的活動：沒有 event_ledger
        cur.execute("DELETE FROM event_ledger")
    say("U_SUPER", "活動結束")
    assert "零打 1 人次 × 60 = 60" in dm("U_SUPER", "本場盈虧")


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
