"""資料庫、遷移、錯誤處理、重複事件、HTTP。"""
import pytest

import main
from tests.conftest import GROUP, TABLES, make_event
from tests.helpers import balance


def test_generic_error_still_replies(say, monkeypatch):
    def boom(_gid):
        raise RuntimeError("unexpected")
    monkeypatch.setattr(main, "build_group_bill", boom)
    assert say("U_A", "群組帳單") == "❌ 發生錯誤，請稍後再試"


def test_duplicate_event_processed_once(say):
    say("U_A", "打球+1")
    assert say("U_B", "+1", event_id="E1").startswith("✅")
    assert say("U_B", "+1", event_id="E1") == ""  # LINE 重送同一個事件
    assert balance("U_B") == (1, 60)


def test_leading_whitespace_with_mentions(say):
    say("U_A", "打球+1")
    assert say("U_SUPER", "  已繳", mentions=["U_A"]).startswith("✅ 已清除 Alice 的帳目（目前 0 次）")


def test_unknown_names_not_refetched_every_time(say, line):
    say("U_A", "打球+1")
    main.add_signup(GROUP, "U_GHOST", "", 1)  # 查不到名稱的人
    line.api.get_group_member_profile.reset_mock()
    say("U_A", "名單")
    say("U_A", "名單")
    calls = [c for c in line.api.get_group_member_profile.call_args_list if c.args[1] == "U_GHOST"]
    assert len(calls) == 1


def test_db_failure_cooldown(monkeypatch, line):
    """連線失敗後 30 秒內不會再嘗試，避免被 Supabase 封鎖。"""
    attempts = []

    def failing_pool(*args, **kwargs):
        attempts.append(1)
        raise main.psycopg2.OperationalError("password authentication failed")

    monkeypatch.setattr(main, "_pool", None)
    monkeypatch.setattr(main, "_last_db_failure", 0.0)
    monkeypatch.setattr(main.pg_pool, "ThreadedConnectionPool", failing_pool)
    for _ in range(2):
        with pytest.raises(main.DatabaseUnavailable), main.db_cursor():
            pass
    assert len(attempts) == 1

    main.handle_message(make_event("查帳", "U_A"))
    assert line.last == "❌ 資料庫暫時無法連線，請稍後再試"
    monkeypatch.setattr(main, "_last_db_failure", 0.0)


def test_database_url_is_trimmed(monkeypatch):
    fp = main.dsn_fingerprint("postgresql://postgres.abc:secret@h:5432/postgres")
    assert "user=postgres.abc" in fp and "pw_len=6" in fp and "secret" not in fp


def test_migration_from_old_schema(db):
    """舊版資料庫升級：欠款換算成金額、年繳會員轉成今年年繳且舊帳歸零。"""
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
        cur.execute("""CREATE TABLE signups (user_id TEXT, group_id TEXT, name TEXT DEFAULT '',
                       count INTEGER DEFAULT 1, signup_time INTEGER DEFAULT 0,
                       PRIMARY KEY (user_id, group_id))""")
        cur.execute("""CREATE TABLE yearly_members (user_id TEXT, group_id TEXT,
                       name TEXT DEFAULT '', PRIMARY KEY (user_id, group_id))""")
        cur.execute("INSERT INTO config VALUES ('default','price','60'), ('G50','price','50'),"
                    " ('G50','auto_open_days','3')")
        cur.execute("INSERT INTO users (user_id, group_id, name, count) VALUES"
                    " ('U1','G50','A',3), ('U2','G60','B',2), ('UY','G60','Y',4)")
        cur.execute("INSERT INTO yearly_members VALUES ('UY','G60','Y')")
        cur.execute("INSERT INTO events VALUES ('G50', 0, 2000000000, 0)")
        cur.execute("INSERT INTO signups (user_id, group_id, name, count) VALUES ('U1','G50','A',1)")
    main._schema_ready = False
    assert main.init_tables()
    assert balance("U1", "G50") == (3, 150)
    assert balance("U2", "G60") == (2, 120)
    assert balance("UY", "G60") == (4, 0)
    assert main.get_membership("UY", "G60")[0] == "年繳"
    with main.db_cursor() as cur:
        cur.execute("SELECT price, expires_at FROM events WHERE group_id='G50'")
        assert cur.fetchone() == (50, main.NO_EXPIRY)  # 進行中的活動改成不會自動結束
        cur.execute("SELECT count, member_slot FROM signups WHERE group_id='G50'")
        assert cur.fetchone() == (1, False)
        cur.execute("SELECT COUNT(*) FROM config WHERE key='auto_open_days'")
        assert cur.fetchone()[0] == 0
    # 再跑一次不會重複換算
    assert main.init_tables()
    assert balance("U1", "G50") == (3, 150)
    # 上線前就在的人都算用過第一次免費（老朋友不適用）
    with main.db_cursor() as cur:
        cur.execute("SELECT DISTINCT trial_state FROM users")
        assert cur.fetchall() == [("used",)]
    # 舊活動還能繼續報名，老朋友照常收費
    assert main.add_signup("G50", "U1", "A", 1).status == "ok"
    assert balance("U1", "G50") == (4, 200)


def test_http_routes(db):
    from fastapi.testclient import TestClient
    with TestClient(main.app) as client:
        assert client.get("/").status_code == 200
        assert client.head("/").status_code == 200
        r = client.post("/callback", content="{}", headers={"X-Line-Signature": "bad"})
        assert r.status_code == 400


def _signed_webhook(events: list[dict]) -> tuple[str, str]:
    import base64
    import hashlib
    import hmac
    import json
    body = json.dumps({"destination": "U_BOT", "events": events}, ensure_ascii=False)
    sig = base64.b64encode(hmac.new(b"test_secret", body.encode(), hashlib.sha256).digest()).decode()
    return body, sig


def _text_event(text: str, user_id: str, event_id: str, mentionees: list[dict] | None = None):
    message = {"type": "text", "id": event_id, "text": text, "quoteToken": "q"}
    if mentionees:
        message["mention"] = {"mentionees": mentionees}
    return {
        "type": "message", "mode": "active", "timestamp": 1, "replyToken": f"rt-{event_id}",
        "webhookEventId": event_id, "deliveryContext": {"isRedelivery": False},
        "source": {"type": "group", "groupId": GROUP, "userId": user_id},
        "message": message,
    }


def test_real_signed_webhook_end_to_end(db, line):
    """用真正的 LINE webhook 格式（含簽章、@提及）走完整條路徑。"""
    from fastapi.testclient import TestClient
    with TestClient(main.app) as client:
        for event in (
            _text_event("打球+1", "U_A", "E-open"),
            _text_event("Bobby +2", "U_SUPER", "E-admin",
                        [{"index": 0, "length": 6, "type": "user", "userId": "U_B"}]),
        ):
            body, sig = _signed_webhook([event])
            assert client.post("/callback", content=body,
                               headers={"X-Line-Signature": sig}).status_code == 200
        # 重送同一個事件不會重複記帳
        body, sig = _signed_webhook([_text_event("Bobby +2", "U_SUPER", "E-admin",
                                     [{"index": 0, "length": 6, "type": "user", "userId": "U_B"}])])
        client.post("/callback", content=body, headers={"X-Line-Signature": sig})
    assert line.replies[0].startswith("🏸 開團囉！")
    assert line.replies[1].startswith("✅ Bobby +2")
    assert len(line.replies) == 2
    assert balance("U_B") == (2, 120)
