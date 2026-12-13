"""記帳機器人行為測試（使用真正的 PostgreSQL）。"""
from __future__ import annotations

import threading

import pytest

import main
from tests.conftest import GROUP, TABLES


def balance(uid: str, group: str = GROUP) -> tuple[int, int]:
    return main.get_balance(uid, group)


# ── 開團、報名、扣次數 ─────────────────────────────────────────────

def test_open_signup_and_minus(say):
    assert say("U_A", "+1") == "活動尚未開始"
    assert say("U_A", "今天打球+1") == "報名成功，累計人數 1 人"
    assert say("U_B", "+2") == "報名成功，累計人數 3 人"
    assert say("U_B", "+") == "✅ 累計人數 4 人"
    assert balance("U_B") == (3, 180)

    assert say("U_B", "-1") == "✅ 累計人數 3 人"
    assert balance("U_B") == (2, 120)
    assert say("U_B", "-5") == "⚠️ 次數不足，目前最多可扣 2 次"
    assert say("U_B", "-2") == "本次不報名，累計人數 1 人"
    assert balance("U_B") == (0, 0)
    assert say("U_C", "-1") == "請先「+1」報到"


def test_cannot_open_twice(say):
    say("U_A", "今天打球+1")
    assert say("U_B", "明天打球+1").startswith("⚠️ 活動進行中")


def test_signup_limit(say):
    say("U_SUPER", "設定報名人數上限 3")
    say("U_A", "今天打球+1")
    assert say("U_B", "+2") == "報名成功，累計人數 3 人"
    assert say("U_C", "+1") == "⚠️ 人數已滿（3/3），無法報名"
    assert balance("U_C") == (0, 0)


def test_max_per_action(say):
    say("U_A", "今天打球+1")
    assert say("U_B", "+11") == "⚠️ 單次最多 +10 次"
    assert say("U_B", "+abc") == "❌ 請輸入有效整數（如 +、+5）"


def test_concurrent_signups_never_exceed_limit(db):
    """30 個人同時 +1，上限 10 人：剛好 10 人報名成功。"""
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
    assert results.count("full") == 21
    with main.db_cursor() as cur:
        cur.execute("SELECT SUM(count) FROM signups WHERE group_id=%s", (GROUP,))
        assert cur.fetchone()[0] == 10
        cur.execute("SELECT SUM(count) FROM users WHERE group_id=%s", (GROUP,))
        assert cur.fetchone()[0] == 10


def test_admin_mention_plus_minus(say):
    say("U_SUPER", "今天打球+1")
    assert say("U_SUPER", "+2", mentions=["U_A"]) == "報名成功（@Alice），累計人數 3 人"
    assert balance("U_A") == (2, 120)
    assert say("U_SUPER", "-1", mentions=["U_A"]) == "✅ 累計人數 2 人"
    assert say("U_SUPER", "-1", mentions=["U_A"]) == "本次不報名（@Alice），累計人數 1 人"
    assert say("U_SUPER", "-1", mentions=["U_B"]) == "@Bobby 尚未報到"


def test_non_admin_mention_plus_signs_up_self(say):
    """非管理員打「@人 +1」維持舊行為：報名自己。"""
    say("U_A", "今天打球+1")
    say("U_B", "+1", mentions=["U_C"])
    assert balance("U_B") == (1, 60)
    assert balance("U_C") == (0, 0)


def test_end_event_keeps_balance(say):
    say("U_A", "今天打球+1")
    assert say("U_SUPER", "活動結束") == "✅ 活動已結束"
    assert say("U_A", "名單") == "目前沒有進行中的活動"
    assert balance("U_A") == (1, 60)
    assert say("U_SUPER", "活動結束") == "目前沒有進行中的活動"


# ── 單價快照 ──────────────────────────────────────────────────────

def test_price_change_does_not_affect_past_events(say):
    say("U_A", "今天打球+1")
    say("U_SUPER", "活動結束")
    assert balance("U_A") == (1, 60)

    assert say("U_SUPER", "設定單價 80") == "✅ 單價已設定為 80 元"
    assert balance("U_A") == (1, 60)  # 舊場次不變

    say("U_A", "今天打球+1")
    assert balance("U_A") == (2, 140)
    assert "2 次，應繳 140 元" in say("U_A", "查帳")


def test_price_change_during_event_reprices_current_event_only(say):
    say("U_A", "今天打球+1")
    say("U_SUPER", "活動結束")
    say("U_A", "今天打球+1")
    say("U_B", "+2")
    reply = say("U_SUPER", "設定單價 100")
    assert "本次活動已報名的 3 人次一併調整" in reply
    assert balance("U_A") == (2, 160)  # 上一場 60 + 這一場 100
    assert balance("U_B") == (2, 200)
    say("U_B", "-1")  # 用本場單價退
    assert balance("U_B") == (1, 100)


def test_migration_converts_count_to_amount(db):
    """舊版資料庫（沒有 amount 欄位）升級後，欠款 = 次數 × 各群組單價。"""
    with main.db_cursor() as cur:
        for table in TABLES:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
        cur.execute("""CREATE TABLE users (user_id TEXT, group_id TEXT, name TEXT DEFAULT '',
                       count INTEGER DEFAULT 0, last_fetch INTEGER DEFAULT 0,
                       PRIMARY KEY (user_id, group_id))""")
        cur.execute("""CREATE TABLE config (group_id TEXT, key TEXT, value TEXT,
                       PRIMARY KEY (group_id, key))""")
        cur.execute("""CREATE TABLE events (group_id TEXT PRIMARY KEY, started_at INTEGER,
                       expires_at INTEGER, total_count INTEGER DEFAULT 0)""")
        cur.execute("INSERT INTO config VALUES ('default','price','60'), ('G50','price','50'),"
                    " ('G50','auto_open_days','3')")
        cur.execute("INSERT INTO users (user_id, group_id, name, count) VALUES"
                    " ('U1','G50','A',3), ('U2','G60','B',2)")
        cur.execute("INSERT INTO events VALUES ('G50', 0, 2000000000, 0)")
    main._schema_ready = False
    assert main.init_tables()
    assert balance("U1", "G50") == (3, 150)
    assert balance("U2", "G60") == (2, 120)
    with main.db_cursor() as cur:
        cur.execute("SELECT price FROM events WHERE group_id='G50'")
        assert cur.fetchone()[0] == 50
        cur.execute("SELECT COUNT(*) FROM config WHERE key='auto_open_days'")
        assert cur.fetchone()[0] == 0
    # 再跑一次不會重複換算
    assert main.init_tables()
    assert balance("U1", "G50") == (3, 150)


# ── 帳單與繳費 ────────────────────────────────────────────────────

def test_group_bill_excludes_yearly_members(say):
    say("U_A", "今天打球+1")
    say("U_B", "+2")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    bill = say("U_C", "群組帳單")
    assert "@Bobby: 2次 / 120元" in bill
    assert "Alice" not in bill
    assert "應繳 0 元（年繳會員）" in say("U_A", "查帳")


def test_paid_with_self_and_mentions(say):
    say("U_SUPER", "今天打球+1")
    say("U_A", "+1")
    assert say("U_SUPER", "已繳 我", mentions=["U_A"]) == "✅ 已清除 @Alice, @社長Willie 的帳目（目前 0 次）"
    assert balance("U_SUPER") == (0, 0)
    assert balance("U_A") == (0, 0)
    assert say("U_C", "群組帳單") == "✅ 目前無欠款"


def test_paid_can_target_super_admin(say):
    """一般管理員可以替超級管理員登記繳費（舊版會跳過 ADMIN_ID）。"""
    say("U_SUPER", "今天打球+1")
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    assert "@社長Willie" in say("U_A", "已繳", mentions=["U_SUPER"])
    assert balance("U_SUPER") == (0, 0)


def test_paid_by_plain_name(say):
    say("U_B", "今天打球+1")
    assert say("U_SUPER", "已繳 Bobby") == "✅ 已清除 @Bobby 的帳目（目前 0 次）"
    assert say("U_SUPER", "已繳") .startswith("❌")


def test_yearly_self(say):
    assert say("U_SUPER", "年繳加入 我") == "✅ 已將 @社長Willie 設為年繳會員"
    assert "社長Willie" in say("U_SUPER", "年繳名單")
    assert say("U_SUPER", "年繳移除 我") == "✅ 已將 @社長Willie 移出年繳會員"
    say("U_SUPER", "年繳加入", mentions=["U_A", "U_B"])
    assert say("U_SUPER", "年繳全部移除") == "✅ 已移除全部 2 位年繳會員"


# ── 管理員權限 ────────────────────────────────────────────────────

def test_non_admin_cannot_use_admin_commands(say):
    say("U_A", "今天打球+1")
    assert say("U_A", "設定單價 10") == ""
    assert say("U_A", "已繳 我") == ""
    assert say("U_A", "管理員加入", mentions=["U_B"]) == ""
    assert main.get_price(GROUP) == 60


def test_group_admin_chain(say):
    assert say("U_SUPER", "管理員加入", mentions=["U_A"]) == "✅ 已將 @Alice 設為管理員"
    assert say("U_A", "管理員加入", mentions=["U_B"]) == "✅ 已將 @Bobby 設為管理員"
    assert say("U_B", "設定單價 70") == "✅ 單價已設定為 70 元"
    names = say("U_C", "管理員名單")
    assert "社長Willie（超級管理員）" in names and "Alice" in names and "Bobby" in names

    assert say("U_B", "管理員移除", mentions=["U_A"]) == "✅ 已將 @Alice 移除管理員"
    assert say("U_A", "設定單價 10") == ""
    assert "無法移除" in say("U_B", "管理員移除", mentions=["U_SUPER"])
    assert main.is_super_admin("U_SUPER")


def test_group_admin_is_per_group(say):
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    assert say("U_A", "設定單價 70", group_id="G_OTHER") == ""
    assert main.get_price("G_OTHER") == 60


def test_high_risk_commands_super_only(say):
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    say("U_B", "今天打球+1")
    for command in ("重置全部", "全部帳單", "退出群組", "狀態"):
        assert say("U_A", command) == "", command
    assert balance("U_B") == (1, 60)
    assert "群組帳單" not in say("U_A", "全部帳單")

    assert "Bobby" in say("U_SUPER", "全部帳單")
    assert say("U_SUPER", "重置全部").startswith("✅")
    assert balance("U_B") == (0, 0)
    assert main.is_group_admin("U_A", GROUP)  # 管理員名單保留


def test_help_by_role(say):
    say("U_SUPER", "管理員加入", mentions=["U_A"])
    member = say("U_C", "幫助")
    admin = say("U_A", "幫助")
    sup = say("U_SUPER", "幫助")
    assert "管理員指令" not in member
    assert "管理員指令" in admin and "超級管理員指令" not in admin
    assert "超級管理員指令" in sup
    for text in (member, admin, sup):
        assert "開團設定" not in text and "測試" not in text


def test_removed_commands_do_nothing(say):
    for command in ("開團設定查看", "開團設定關閉", "測試", "開團功能測試"):
        assert say("U_SUPER", command) == "", command


# ── 其他設定 ──────────────────────────────────────────────────────

def test_event_duration_is_per_group(say):
    say("U_SUPER", "設定活動時間 2")
    say("U_A", "今天打球+1")
    say("U_A", "今天打球+1", group_id="G_OTHER")
    assert main.get_event_remaining_hours(GROUP) in (1, 2)
    assert main.get_event_remaining_hours("G_OTHER") in (29, 30)


def test_list_message(say):
    say("U_A", "今天打球+1")
    say("U_B", "+2")
    say("U_SUPER", "年繳加入", mentions=["U_A"])
    text = say("U_C", "名單")
    assert "1. @Bobby (2人)" in text
    assert "2. @Alice (1人) [年繳]" in text
    assert "👥 報名：3 人 / 上限：10 人" in text


# ── 資料庫連線 ────────────────────────────────────────────────────

def test_db_failure_cooldown(monkeypatch, line):
    """連線失敗後 30 秒內不會再嘗試，避免被 Supabase 封鎖。"""
    attempts = []

    def failing_pool(*args, **kwargs):
        attempts.append(1)
        raise main.psycopg2.OperationalError("password authentication failed")

    monkeypatch.setattr(main, "_pool", None)
    monkeypatch.setattr(main, "_last_db_failure", 0.0)
    monkeypatch.setattr(main.pg_pool, "ThreadedConnectionPool", failing_pool)
    with pytest.raises(main.DatabaseUnavailable), main.db_cursor():
        pass
    with pytest.raises(main.DatabaseUnavailable), main.db_cursor():
        pass
    assert len(attempts) == 1

    # 收到訊息時回覆友善的錯誤，不會整個掛掉
    from tests.conftest import make_event
    main.handle_message(make_event("查帳", "U_A"))
    assert line.last == "❌ 資料庫暫時無法連線，請稍後再試"
    monkeypatch.setattr(main, "_last_db_failure", 0.0)


def test_http_routes(db):
    from fastapi.testclient import TestClient
    client = TestClient(main.app)
    assert client.get("/").status_code == 200
    assert client.head("/").status_code == 200
    r = client.post("/callback", content="{}", headers={"X-Line-Signature": "bad"})
    assert r.json() == "Invalid signature"
