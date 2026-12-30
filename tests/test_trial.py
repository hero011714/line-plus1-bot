"""第一次零打免費：只給上線後才出現的新朋友。"""
import main
from tests.helpers import balance, signup_count


def test_new_person_first_signup_free(say):
    say("U_A", "打球+1")
    reply = say("U_NEW", "+1")
    assert "🎁 Newbie 第一次零打免費！" in reply
    assert "Newbie (首次免費)" in reply
    assert balance("U_NEW") == (1, 0)
    say("U_SUPER", "活動結束")
    say("U_A", "打球+1")
    assert "第一次零打免費" not in say("U_NEW", "+1")  # 第二次就收費
    assert balance("U_NEW") == (2, 60)


def test_regulars_not_free(say):
    say("U_A", "打球+1")
    assert "免費" not in say("U_B", "+1")
    assert balance("U_B") == (1, 60)


def test_only_self_is_free(say):
    say("U_A", "打球+1")
    say("U_NEW", "+2")
    assert balance("U_NEW") == (2, 60)
    say("U_NEW", "-1")  # 先扣掉付費的朋友
    assert balance("U_NEW") == (1, 0)


def test_cancel_restores_trial(say):
    say("U_A", "打球+1")
    say("U_NEW", "+1")
    say("U_NEW", "-1")
    assert balance("U_NEW") == (0, 0)
    say("U_SUPER", "活動結束")
    say("U_A", "打球+1")
    assert "第一次零打免費" in say("U_NEW", "+1")
    assert balance("U_NEW") == (1, 0)


def test_new_opener_free(say):
    opened = say("U_NEW", "打球+1")
    assert "🎁 Newbie 第一次零打免費！" in opened
    assert balance("U_NEW") == (1, 0)


def test_waitlist_promotion_first_time_free(say):
    say("U_SUPER", "設定報名人數上限 1")
    say("U_A", "打球+1")
    assert say("U_NEW", "+1").startswith("⏳")
    say("U_A", "-1")
    assert balance("U_NEW") == (1, 0)
    assert signup_count("U_NEW") == 1


def test_admin_signup_not_free_and_uses_trial(say):
    say("U_A", "打球+1")
    reply = say("U_SUPER", "+1", mentions=["U_NEW"])
    assert "免費" not in reply
    assert balance("U_NEW") == (1, 60)
    say("U_SUPER", "活動結束")
    say("U_A", "打球+1")
    say("U_NEW", "+1")  # 已經參加過了，不再免費
    assert balance("U_NEW") == (2, 120)


def test_member_participation_uses_trial(say):
    say("U_SUPER", "年繳加入", mentions=["U_NEW"])
    say("U_A", "打球+1")  # 會員自動上名單＝參加過了
    say("U_SUPER", "會員移除", mentions=["U_NEW"])
    say("U_SUPER", "活動結束")
    say("U_A", "打球+1")
    say("U_NEW", "+1")
    assert balance("U_NEW") == (2, 60)


def test_played_in_another_club_is_not_first_time(say):
    say("U_A", "打球+1")
    assert "第一次零打免費" in say("U_NEW", "+1")
    say("U_A", "打球+1", group_id="G_OTHER")  # 第一次先提醒綁定
    say("U_A", "打球+1", group_id="G_OTHER")
    assert "免費" not in say("U_NEW", "+1", group_id="G_OTHER")
    assert main.get_balance("U_NEW", "G_OTHER") == (1, 60)
    assert "第一次零打免費" in say("U_NEW2", "+1", group_id="G_OTHER")  # 真的新朋友照樣免費


def test_only_chatting_elsewhere_keeps_trial(say, dm):
    say("U_NEW", "哈囉", group_id="G_OTHER")  # 只講過話、沒打過
    dm("U_NEW", "查帳")
    say("U_A", "打球+1")
    assert "第一次零打免費" in say("U_NEW", "+1")
