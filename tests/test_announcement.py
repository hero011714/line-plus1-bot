"""社團公告。"""
from tests.conftest import GROUP
from tests.test_infra import _signed_webhook

import main

NOTICE = "每週四 20:00～22:00 XX國小體育館\n零打 60 元，請準時繳費"


def test_set_and_view(say):
    assert say("U_C", "社團公告") == "目前沒有社團公告"
    reply = say("U_SUPER", "設定社團公告\n" + NOTICE)
    confirm, notice = reply.split("\n<NEXT>\n")
    assert confirm.startswith("✅ 社團公告已更新")
    assert notice == "📢 社團公告\n\n" + NOTICE  # 第二則只有公告，方便長按設成 LINE 公告
    assert say("U_C", "社團公告") == "📢 社團公告\n\n" + NOTICE  # 換行保留


def test_replace_and_delete(say):
    say("U_SUPER", "設定社團公告\n舊公告")
    say("U_SUPER", "設定社團公告 新公告")
    assert say("U_C", "社團公告") == "📢 社團公告\n\n新公告"
    assert say("U_SUPER", "刪除社團公告") == "✅ 已刪除社團公告"
    assert say("U_SUPER", "刪除社團公告") == "目前沒有社團公告"


def test_group_admin_can_set_member_cannot(say):
    say("U_SUPER", "設定管理員", mentions=["U_A"])
    assert say("U_A", "設定社團公告\n幹部設定").startswith("✅")
    assert say("U_C", "設定社團公告\n亂改") == ""
    assert say("U_C", "刪除社團公告") == ""
    assert say("U_C", "社團公告").endswith("幹部設定")


def test_validation(say):
    assert say("U_SUPER", "設定社團公告") == "❌ 請在「設定社團公告」後面換行，輸入公告內容"
    assert say("U_SUPER", "設定社團公告\n" + "字" * 4801).startswith("❌ 公告太長了")


def test_per_group(say):
    say("U_SUPER", "設定社團公告\nA群公告")
    assert say("U_C", "社團公告", group_id="G_OTHER") == "目前沒有社團公告"


def test_leave_group_clears_announcement(say):
    say("U_SUPER", "設定社團公告\n保留")
    say("U_SUPER", "退出群組")
    say("U_SUPER", "確認")
    assert main.get_announcement(GROUP) is None


def _member_joined(user_ids, event_id):
    return {
        "type": "memberJoined", "mode": "active", "timestamp": 1,
        "replyToken": f"rt-{event_id}", "webhookEventId": event_id,
        "deliveryContext": {"isRedelivery": False},
        "source": {"type": "group", "groupId": GROUP},
        "joined": {"members": [{"type": "user", "userId": u} for u in user_ids]},
    }


def test_new_member_welcomed_with_announcement(db, line):
    from fastapi.testclient import TestClient
    main.set_announcement(GROUP, "記得帶{球拍}", "U_SUPER")
    with TestClient(main.app) as client:
        body, sig = _signed_webhook([_member_joined(["U_NEW", "U_NEW2"], "J1")])
        assert client.post("/callback", content=body,
                           headers={"X-Line-Signature": sig}).status_code == 200
        client.post("/callback", content=body, headers={"X-Line-Signature": sig})  # 重送
    assert len(line.replies) == 1
    text = line.replies[0]
    assert text.startswith("👋 歡迎 @Newbie、@Rookie 加入！")
    assert "📢 社團公告\n\n記得帶｛球拍｝" in text  # 大括號不會被當成 @
    assert line.mentioned[-1] == ["U_NEW", "U_NEW2"]


def test_new_member_welcome_without_announcement(db, line):
    from fastapi.testclient import TestClient
    with TestClient(main.app) as client:
        body, sig = _signed_webhook([_member_joined(["U_NEW"], "J2")])
        client.post("/callback", content=body, headers={"X-Line-Signature": sig})
    assert line.replies[0] == "👋 歡迎 @Newbie 加入！\n\n輸入「幫助」查看機器人指令"
