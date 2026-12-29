"""開團、報名、取消、候補。"""
import threading

import main
from tests.conftest import GROUP
from tests.helpers import balance, signup_count, waitlist


def test_open_and_signup_show_full_list(say):
    assert say("U_A", "+1") == "活動尚未開始，打「打球+1」開團"
    opened = say("U_A", "打球+1")
    assert opened.startswith("🏸 開團囉！")
    assert "🏸 打球名單\n👥 已報名 1／10 人・剩 9 位" in opened
    assert "1. Alice" in opened

    reply = say("U_B", "+2")
    assert reply.startswith("✅ Bobby +2")
    assert "已報名 3／10 人・剩 7 位" in reply
    assert "2. Bobby\n3. Bobby (+1)" in reply
    assert balance("U_B") == (2, 120)


def test_minus(say):
    say("U_A", "打球+1")
    say("U_B", "+3")
    reply = say("U_B", "-1")
    assert reply.startswith("➖ Bobby -1") and "2. Bobby\n3. Bobby (+1)" in reply
    assert balance("U_B") == (2, 120)
    assert say("U_B", "-5") == "⚠️ 次數不足，目前最多可扣 2 次"
    reply = say("U_B", "-2")
    assert "Bobby" not in reply.split("\n", 1)[1]  # 名單上已經沒有 Bobby
    assert balance("U_B") == (0, 0)
    assert say("U_C", "-1") == "請先「+1」報名"


def test_old_open_commands_point_to_new_one(say):
    assert say("U_A", "今天打球+1") == "開團指令已改成「打球+1」"
    assert not main.is_event_active(GROUP)


def test_cannot_open_twice(say):
    say("U_A", "打球+1")
    assert say("U_B", "打球+1") == "⚠️ 上一場還沒結束，請管理員打「活動結束」後再開團"


def test_admin_open_while_active_finishes_previous(say, clock):
    say("U_A", "打球+1")
    say("U_B", "+1")
    clock.advance(days=7)
    prompt = say("U_SUPER", "打球+1")
    assert prompt.startswith("⚠️ 上一場（03/10（二）開團）還沒結束。")
    assert say("U_SUPER", "確認").startswith("🏸 開團囉！")
    assert balance("U_B") == (1, 60)  # 上一場的帳還在
    assert "Bobby 1 場" in say("U_C", "出席統計")  # 上一場有記出席


def test_input_validation(say):
    say("U_A", "打球+1")
    assert say("U_B", "+11") == "⚠️ 單次最多 +10 次"
    assert say("U_B", "+abc") == "❌ 請輸入有效整數（如 +、+5）"
    assert say("U_B", "-abc") == "❌ 請輸入有效整數（如 -、-5）"


def test_waitlist_and_promotion(say, line):
    say("U_SUPER", "設定報名人數上限 3")
    say("U_A", "打球+1")
    say("U_B", "+2")
    assert say("U_C", "+2") == "⚠️ 人數已滿（3/3），無法報名"  # 候補只收 +1
    reply = say("U_C", "+1")
    assert reply.startswith("⏳ Carol 已加入候補（第 1 位）")
    assert "⏳ 候補（1／2）" in reply
    say("U_D", "+1")
    assert say("U_E", "+1") == "⚠️ 人數已滿（3/3），候補也已滿"
    assert say("U_C", "+1") == "⏳ Carol 已在候補第 1 位"
    assert say("U_A", "+1") == "⚠️ 人數已滿（3/3），無法報名"  # 已在名單上的人不排候補
    assert balance("U_C") == (0, 0)  # 候補不收費

    reply = say("U_B", "-1")
    assert "🎉 @Carol 候補遞補成功！" in reply
    assert line.mentioned[-1] == ["U_C"]  # 真的 @ 了 Carol
    assert balance("U_C") == (1, 60)
    assert waitlist() == ["U_D"]


def test_waitlisted_can_leave(say):
    say("U_SUPER", "設定報名人數上限 1")
    say("U_A", "打球+1")
    say("U_B", "+1")
    assert say("U_B", "-1").startswith("➖ Bobby 退出候補")
    assert waitlist() == []


def test_minus_two_promotes_two(say):
    say("U_SUPER", "設定報名人數上限 2")
    say("U_A", "打球+1")
    say("U_A", "+1")
    say("U_B", "+1")
    say("U_C", "+1")
    reply = say("U_A", "-2")
    assert "@Bobby、@Carol 候補遞補成功" in reply
    assert waitlist() == []


def test_raising_limit_promotes_waitlist(say):
    say("U_SUPER", "設定報名人數上限 1")
    say("U_A", "打球+1")
    say("U_B", "+1")
    reply = say("U_SUPER", "設定報名人數上限 2")
    assert "🎉 @Bobby 候補遞補成功！" in reply
    assert signup_count("U_B") == 1


def test_concurrent_signups_never_exceed_limit(db):
    """30 個人同時 +1，上限 10 人：剛好 10 人報名，2 人候補。"""
    from tests.conftest import mark_regulars
    mark_regulars(["U_OPEN"] + [f"U_{i}" for i in range(30)], GROUP)
    main.set_signup_limit(GROUP, 10)
    main.open_event(GROUP, "U_OPEN", "Opener")
    results = []

    def worker(i):
        results.append(main.add_signup(GROUP, f"U_{i}", f"User{i}", 1).status)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(30)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert results.count("ok") == 9
    assert results.count("waitlisted") == 2
    assert results.count("waitlist_full") == 19
    with main.db_cursor() as cur:
        cur.execute("SELECT SUM(count) FROM signups WHERE group_id=%s", (GROUP,))
        assert cur.fetchone()[0] == 10
        cur.execute("SELECT SUM(amount) FROM users WHERE group_id=%s", (GROUP,))
        assert cur.fetchone()[0] == 600


def test_admin_mention_plus_minus(say):
    say("U_SUPER", "打球+1")
    reply = say("U_SUPER", "+2", mentions=["U_A"])
    assert reply.startswith("✅ Alice +2") and "已報名 3／10 人" in reply
    assert balance("U_A") == (2, 120)
    assert say("U_SUPER", "-1", mentions=["U_A"]).startswith("➖ Alice -1")
    assert say("U_SUPER", "-1", mentions=["U_B"]) == "Bobby 不在名單上"
    assert say("U_SUPER", "-9", mentions=["U_A"]) == "⚠️ 次數不足，Alice 目前最多可扣 1 次"


def test_non_admin_mention_plus_signs_up_self(say):
    say("U_A", "打球+1")
    say("U_B", "+1", mentions=["U_C"])
    assert balance("U_B") == (1, 60)
    assert balance("U_C") == (0, 0)


def test_end_event_keeps_balance(say):
    say("U_A", "打球+1")
    assert say("U_SUPER", "活動結束") == "✅ 活動已結束"
    assert say("U_A", "名單") == "目前沒有進行中的活動"
    assert balance("U_A") == (1, 60)
    assert say("U_SUPER", "活動結束") == "目前沒有進行中的活動"


def test_event_never_expires_automatically(say, clock):
    say("U_A", "打球+1")
    clock.advance(days=6)  # 提早一週開團，會員有時間 -1
    main.cleanup_stale_data()
    assert main.is_event_active(GROUP)
    assert say("U_B", "+1").startswith("✅ Bobby +1")
    assert say("U_SUPER", "活動結束") == "✅ 活動已結束"


# ── 單價 ──────────────────────────────────────────────────────────

def test_price_change_applies_from_next_event(say):
    say("U_A", "打球+1")
    assert say("U_SUPER", "設定單價 80") == "✅ 單價已設定為 80 元（下次開團開始適用）"
    say("U_B", "+1")  # 本場還是 60
    assert balance("U_B") == (1, 60)
    say("U_SUPER", "活動結束")
    say("U_B", "打球+1")  # 下一場 80
    assert balance("U_B") == (2, 140)
    assert balance("U_A") == (1, 60)


def test_paid_user_not_recharged_by_price_change(say):
    """已繳清的人，改單價後不會多出欠款（舊版的 bug）。"""
    say("U_A", "打球+1")
    say("U_SUPER", "已繳", mentions=["U_A"])
    say("U_SUPER", "設定單價 100")
    assert balance("U_A") == (0, 0)


def test_minus_refunds_at_event_price(say):
    say("U_A", "打球+1")
    say("U_B", "+2")
    say("U_SUPER", "設定單價 100")
    say("U_B", "-1")
    assert balance("U_B") == (1, 60)


def test_list_format(say):
    say("U_SUPER", "設定報名人數上限 4")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    say("U_B", "打球+1")
    say("U_A", "+1")
    reply = say("U_C", "+1")
    assert reply == (
        "✅ Carol +1\n\n"
        "🏸 打球名單\n"
        "👥 已報名 4／4 人・已額滿 🈵\n\n"
        "1. Alice [年繳]\n"
        "2. Alice (+1)\n"  # 帶的朋友列在本人正下方
        "3. Bobby\n"
        "4. Carol\n\n"
        "⏳ 候補（0／2）：額滿後 +1 可排候補"
    )
