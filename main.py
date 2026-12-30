"""LINE 羽球社團記帳機器人。

結構：
- 資料庫層：連線池、交易、啟動時的資料表建立與遷移
- 會員：季繳／半年繳／年繳，以月份計算，最晚到當年 12 月底
- 帳務：開團（會員自動上名單）、報名、扣次數、候補、單價、繳費
  每個會改帳的動作都在單一交易內、用群組鎖排隊執行
- 每日工作：會員到期提醒與移除、清理過期資料（由 cron ping 觸發）
- 權限：超級管理員（ADMIN_ID）與各群組的管理員
- LINE 指令處理：handle_message
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import threading
import time
from collections.abc import Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone

import psycopg2
from fastapi import FastAPI, Request, Response
from linebot.v3 import WebhookHandler
from linebot.v3.exceptions import InvalidSignatureError
from linebot.v3.messaging import (
    ApiClient,
    Configuration,
    MentionSubstitutionObject,
    MessagingApi,
    PushMessageRequest,
    ReplyMessageRequest,
    TextMessage,
    TextMessageV2,
    UserMentionTarget,
)
from linebot.v3.webhooks import JoinEvent, LeaveEvent, MemberJoinedEvent, MessageEvent, TextMessageContent
from psycopg2 import pool as pg_pool
from starlette.concurrency import run_in_threadpool

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("line-bot")

CHANNEL_SECRET = os.getenv("CHANNEL_SECRET", "")
CHANNEL_ACCESS_TOKEN = os.getenv("CHANNEL_ACCESS_TOKEN", "")
ADMIN_ID = os.getenv("ADMIN_ID", "")
# 去掉前後空白與引號：從後台複製時很容易多帶
DATABASE_URL = os.getenv("DATABASE_URL", "").strip().strip('"').strip("'").strip()

DEFAULT_PRICE = 60
DEFAULT_SIGNUP_LIMIT = 10
# 活動不會自動結束（要打「活動結束」），expires_at 一律設成這個值
NO_EXPIRY = 2_147_483_647
DEFAULT_MAX_PER_ACTION = 10
PROFILE_REFRESH_SECONDS = 86400
WAITLIST_SIZE = 2
MAX_FUND_AMOUNT = 10_000_000  # 金額和設定值的上限，擋掉打錯的數字
ANNOUNCEMENT_MAX_LENGTH = 4800  # LINE 單則訊息上限 5000 字，留空間給標題
CONFIRM_SECONDS = 60
REMIND_DAYS_BEFORE = 7
REMINDER_HOUR = 10  # 台灣時間幾點之後才發到期提醒
DAILY_TASK_INTERVAL = 600  # 每日工作最短間隔（秒）

TW = timezone(timedelta(hours=8))
PLAN_MONTHS = {"季繳": 3, "半年繳": 6, "年繳": 12}

# 連線失敗後的冷卻時間：避免用錯誤密碼一直重試，被 Supabase pooler 暫時封鎖
DB_RETRY_COOLDOWN = 30
DB_MAX_CONNECTIONS = 4

# 已經移除的「開團設定」功能留下的設定值，啟動時清掉
LEGACY_CONFIG_KEYS = (
    "auto_open_days", "auto_open_time", "auto_opened", "auto_open_triggered_date",
    "zero_play_open_days", "zero_play_open_time", "zero_play_open_triggered",
    "schedule_days", "schedule_time", "auto_schedule_days", "auto_schedule_time",
    "auto_schedule_triggered_date",
)

STARTED_AT = time.time()
# Render 會自動提供目前部署的 commit
APP_VERSION = os.getenv("RENDER_GIT_COMMIT", "")[:7]

line_bot_api = MessagingApi(ApiClient(Configuration(access_token=CHANNEL_ACCESS_TOKEN)))
handler = WebhookHandler(CHANNEL_SECRET)


# 這一則訊息實際來自哪個群組（chat），以及它的資料掛在哪個社團（club）。
# 臨時群組綁定到社團後，帳目、設定都用社團的，活動名單則用實際的群組。
_request = threading.local()


def _chat_for(group_id: str) -> str | None:
    """目前處理中的訊息如果來自綁定到 group_id 的臨時群組，回傳那個群組。"""
    chat = getattr(_request, "chat", None)
    return chat if chat and getattr(_request, "club", None) == group_id else None


def now_ts() -> int:
    return int(time.time())


def now_tw() -> datetime:
    return datetime.now(TW)


def today_tw() -> date:
    return now_tw().date()


# ══════════════════════════════════════════════════════════════════
# 資料庫層
# ══════════════════════════════════════════════════════════════════

class DatabaseUnavailable(Exception):
    """資料庫暫時無法使用（未設定、連線失敗或冷卻中）。"""


_pool: pg_pool.ThreadedConnectionPool | None = None
_pool_lock = threading.Lock()
_conn_slots = threading.BoundedSemaphore(DB_MAX_CONNECTIONS)
_last_db_failure = 0.0


def _mark_db_failure(err: Exception) -> None:
    global _last_db_failure
    _last_db_failure = time.time()
    log.error("Database connection failed: %s", err)


def dsn_fingerprint(dsn: str) -> str:
    """連線目標摘要：帳號、主機、密碼長度與雜湊前 8 碼（無法還原密碼），用來比對設定。"""
    try:
        from psycopg2.extensions import parse_dsn
        p = parse_dsn(dsn)
    except Exception as e:
        return f"無法解析 DATABASE_URL：{e}"
    pw = p.get("password", "")
    digest = hashlib.sha256(pw.encode()).hexdigest()[:8]
    return (f"user={p.get('user')} host={p.get('host')} port={p.get('port')} "
            f"db={p.get('dbname')} pw_len={len(pw)} pw_hash={digest}")


def _get_pool() -> pg_pool.ThreadedConnectionPool:
    global _pool
    if _pool is not None:
        return _pool
    with _pool_lock:
        if _pool is not None:
            return _pool
        if not DATABASE_URL:
            raise DatabaseUnavailable("DATABASE_URL 未設定")
        kwargs = {} if "sslmode=" in DATABASE_URL else {"sslmode": "require"}
        log.info("DB target: %s", dsn_fingerprint(DATABASE_URL))
        try:
            _pool = pg_pool.ThreadedConnectionPool(
                1, DB_MAX_CONNECTIONS, dsn=DATABASE_URL, connect_timeout=10, **kwargs
            )
            log.info("Database connected successfully")
        except psycopg2.Error as e:
            _mark_db_failure(e)
            raise DatabaseUnavailable(str(e)) from e
    return _pool


def _reset_pool() -> None:
    """連線池裡的連線都壞了（例如資料庫重啟）：整個重建。"""
    global _pool
    with _pool_lock:
        if _pool is not None:
            try:
                _pool.closeall()
            except Exception:
                log.exception("closing pool failed")
            _pool = None


def _checkout(pool: pg_pool.ThreadedConnectionPool):
    """從連線池取一條可用的連線；閒置太久被伺服器關掉的連線會換一條新的。"""
    last_error: Exception | None = None
    for _ in range(DB_MAX_CONNECTIONS + 1):
        try:
            conn = pool.getconn()
        except psycopg2.Error as e:
            _mark_db_failure(e)
            _reset_pool()
            raise DatabaseUnavailable(str(e)) from e
        try:
            conn.autocommit = True
            with conn.cursor() as c:
                c.execute("SELECT 1")
            return conn
        except psycopg2.Error as e:
            last_error = e
            log.warning("Discarding stale DB connection: %s", e)
            pool.putconn(conn, close=True)
    _mark_db_failure(last_error or Exception("no usable connection"))
    _reset_pool()
    raise DatabaseUnavailable("無法取得可用的資料庫連線")


@contextmanager
def db_cursor(transaction: bool = False) -> Iterator:
    """取得 cursor。transaction=True 時整段在同一個交易裡，出錯會整段回滾。"""
    if time.time() - _last_db_failure < DB_RETRY_COOLDOWN:
        raise DatabaseUnavailable("資料庫連線冷卻中")
    pool = _get_pool()
    if not _conn_slots.acquire(timeout=15):
        raise DatabaseUnavailable("資料庫忙碌中")
    conn = None
    try:
        conn = _checkout(pool)
        conn.autocommit = not transaction
        cur = conn.cursor()
        try:
            yield cur
            if transaction:
                conn.commit()
        except BaseException:
            if transaction and not conn.closed:
                conn.rollback()
            raise
        finally:
            if not cur.closed:
                cur.close()
    except psycopg2.OperationalError as e:
        # 查詢途中連線中斷：這次失敗就好，不進入冷卻
        log.error("Database error: %s", e)
        raise DatabaseUnavailable(str(e)) from e
    finally:
        try:
            if conn is not None:
                pool.putconn(conn, close=bool(conn.closed))
        except psycopg2.Error:
            # 連線池剛好被重建：這條連線直接關掉，名額一定要還（否則漏光後會一直「忙碌中」）
            conn.close()
        finally:
            _conn_slots.release()


def _lock_group(cur, group_id: str) -> None:
    """同一個群組的帳務動作排隊執行，避免同時報名造成超額。交易結束時自動解鎖。"""
    cur.execute("SELECT pg_advisory_xact_lock(1001, hashtext(%s))", (group_id,))


# 設定值的鍵只會是程式裡的常數，不會來自使用者輸入（避免 SQL injection）
_CONFIG_KEYS = {"price", "signup_limit", "max_per_action", "fetch_interval",
                "ball_price_cents", "fee_year", "fee_half", "fee_quarter"}
PLAN_FEE_KEYS = {"年繳": "fee_year", "半年繳": "fee_half", "季繳": "fee_quarter"}


def _config_int_sql(key: str, group_expr: str, fallback: int) -> str:
    """查某群組設定值的 SQL 片段（群組設定 → 預設設定 → 程式預設）。"""
    assert key in _CONFIG_KEYS and group_expr in ("%s", "u.group_id", "e.group_id")
    return (
        f"COALESCE((SELECT value::int FROM config c WHERE c.group_id = {group_expr} "
        f"AND c.key = '{key}'), (SELECT value::int FROM config c WHERE "
        f"c.group_id = 'default' AND c.key = '{key}'), {int(fallback)})"
    )


_schema_ready = False


def ensure_schema() -> None:
    """啟動時如果資料庫連不上，等第一次收到訊息時再建立資料表與遷移。"""
    if not _schema_ready and not init_tables():
        raise DatabaseUnavailable("資料表尚未初始化")


def _table_exists(cur, name: str) -> bool:
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (name,))
    return bool(cur.fetchone()[0])


def init_tables() -> bool:
    """建立資料表並執行遷移。整段在一個交易內，失敗就完全不變。"""
    global _schema_ready
    try:
        with db_cursor(transaction=True) as cur:
            cur.execute("SELECT pg_advisory_xact_lock(1000)")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT NOT NULL,
                    group_id TEXT NOT NULL,
                    name TEXT DEFAULT '',
                    count INTEGER DEFAULT 0,
                    last_fetch INTEGER DEFAULT 0,
                    PRIMARY KEY (user_id, group_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS config (
                    group_id TEXT NOT NULL,
                    key TEXT NOT NULL,
                    value TEXT,
                    PRIMARY KEY (group_id, key)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS signups (
                    user_id TEXT NOT NULL,
                    group_id TEXT NOT NULL,
                    name TEXT DEFAULT '',
                    count INTEGER DEFAULT 1,
                    signup_time INTEGER DEFAULT 0,
                    PRIMARY KEY (user_id, group_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    group_id TEXT PRIMARY KEY,
                    started_at INTEGER DEFAULT 0,
                    expires_at INTEGER DEFAULT 0,
                    total_count INTEGER DEFAULT 0
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS yearly_members (
                    user_id TEXT NOT NULL,
                    group_id TEXT NOT NULL,
                    name TEXT DEFAULT '',
                    PRIMARY KEY (user_id, group_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS group_admins (
                    group_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    name TEXT DEFAULT '',
                    added_by TEXT DEFAULT '',
                    added_at INTEGER DEFAULT 0,
                    PRIMARY KEY (group_id, user_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS waitlist (
                    group_id TEXT NOT NULL,
                    user_id TEXT NOT NULL,
                    name TEXT DEFAULT '',
                    seq BIGSERIAL,
                    PRIMARY KEY (group_id, user_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS venues (
                    group_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    court_fee INTEGER NOT NULL DEFAULT 0,
                    casual_price INTEGER,
                    subsidy_yearly INTEGER NOT NULL DEFAULT 0,
                    sessions_per_year INTEGER NOT NULL DEFAULT 52,
                    members_included BOOLEAN NOT NULL DEFAULT TRUE,
                    PRIMARY KEY (group_id, name)
                )
            """)
            # 每一場的收支（活動結束後名單會刪掉，所以另外存一份）
            cur.execute("""
                CREATE TABLE IF NOT EXISTS event_ledger (
                    group_id TEXT NOT NULL,
                    started_at INTEGER NOT NULL,
                    event_date DATE NOT NULL,
                    venue TEXT NOT NULL DEFAULT '',
                    court_fee INTEGER NOT NULL DEFAULT 0,
                    ball_price_cents INTEGER NOT NULL DEFAULT 0,
                    balls INTEGER,
                    subsidy_share INTEGER NOT NULL DEFAULT 0,
                    casual_income INTEGER NOT NULL DEFAULT 0,
                    casual_units INTEGER NOT NULL DEFAULT 0,
                    headcount INTEGER NOT NULL DEFAULT 0,
                    member_count INTEGER NOT NULL DEFAULT 0,
                    member_share INTEGER NOT NULL DEFAULT 0,
                    finalized BOOLEAN NOT NULL DEFAULT FALSE,
                    PRIMARY KEY (group_id, started_at)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS finance_entries (
                    id BIGSERIAL PRIMARY KEY,
                    group_id TEXT NOT NULL,
                    entry_date DATE NOT NULL,
                    kind TEXT NOT NULL,
                    amount INTEGER NOT NULL,
                    note TEXT DEFAULT '',
                    period_start DATE,
                    period_end DATE,
                    created_by TEXT DEFAULT ''
                )
            """)
            # 社團經費：一筆一筆的收支（正數收入、負數支出），餘額＝總和
            cur.execute("""
                CREATE TABLE IF NOT EXISTS fund_entries (
                    id BIGSERIAL PRIMARY KEY,
                    group_id TEXT NOT NULL,
                    entry_date DATE NOT NULL,
                    amount INTEGER NOT NULL,
                    category TEXT NOT NULL DEFAULT '',
                    note TEXT NOT NULL DEFAULT '',
                    created_by TEXT NOT NULL DEFAULT '',
                    created_at INTEGER NOT NULL DEFAULT 0
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS fund_entries_group "
                        "ON fund_entries (group_id, entry_date)")
            # 零打、會費記錄是誰的：刪除紀錄時可以把帳目恢復
            cur.execute("ALTER TABLE fund_entries ADD COLUMN IF NOT EXISTS "
                        "ref_user TEXT NOT NULL DEFAULT ''")
            cur.execute("ALTER TABLE fund_entries ADD COLUMN IF NOT EXISTS "
                        "ref_count INTEGER NOT NULL DEFAULT 0")
            cur.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS venue TEXT NOT NULL DEFAULT ''")
            # 多個群組共用一個社團：活動記在實際開團的群組，club_id 指向社團
            cur.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS club_id TEXT")
            cur.execute("UPDATE events SET club_id = group_id WHERE club_id IS NULL")
            cur.execute("ALTER TABLE event_ledger ADD COLUMN IF NOT EXISTS "
                        "chat_id TEXT NOT NULL DEFAULT ''")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS group_links (
                    group_id TEXT PRIMARY KEY,
                    club_id TEXT NOT NULL,
                    linked_by TEXT DEFAULT '',
                    linked_at INTEGER DEFAULT 0
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS attendance (
                    group_id TEXT NOT NULL,
                    event_started_at INTEGER NOT NULL,
                    event_date DATE NOT NULL,
                    user_id TEXT NOT NULL,
                    name TEXT DEFAULT '',
                    PRIMARY KEY (group_id, event_started_at, user_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS announcements (
                    group_id TEXT PRIMARY KEY,
                    content TEXT NOT NULL,
                    updated_by TEXT DEFAULT '',
                    updated_at INTEGER DEFAULT 0
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id TEXT PRIMARY KEY,
                    created_at INTEGER NOT NULL
                )
            """)
            # 舊版欄位調整
            cur.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS total_count INTEGER DEFAULT 0")
            cur.execute("ALTER TABLE signups ADD COLUMN IF NOT EXISTS count INTEGER DEFAULT 1")
            cur.execute("ALTER TABLE signups DROP COLUMN IF EXISTS expires_at")
            # member_slot：開團時以會員身分自動上名單（本人免費）
            cur.execute("ALTER TABLE signups ADD COLUMN IF NOT EXISTS "
                        "member_slot BOOLEAN NOT NULL DEFAULT FALSE")
            cur.execute("ALTER TABLE signups ADD COLUMN IF NOT EXISTS seq BIGSERIAL")
            # trial_slot：這一筆用了「第一次零打免費」（本人免費）
            cur.execute("ALTER TABLE signups ADD COLUMN IF NOT EXISTS "
                        "trial_slot BOOLEAN NOT NULL DEFAULT FALSE")
            # trial_consumed：這一筆把第一次資格用掉了（活動取消時要退回）
            cur.execute("ALTER TABLE signups ADD COLUMN IF NOT EXISTS "
                        "trial_consumed BOOLEAN NOT NULL DEFAULT FALSE")

            # 單價快照：帳單改記「金額」，舊欠款用各群組目前的單價換算一次
            cur.execute("""
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'users' AND column_name = 'amount'
            """)
            if not cur.fetchone():
                cur.execute("ALTER TABLE users ADD COLUMN amount INTEGER NOT NULL DEFAULT 0")
                cur.execute(
                    "UPDATE users u SET amount = COALESCE(u.count, 0) * "
                    + _config_int_sql("price", "u.group_id", DEFAULT_PRICE)
                )
                log.info("Migrated users.amount from count x price")
            cur.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS price INTEGER")

            # 第一次零打免費：上線前已經在資料庫裡的人都算「用過了」（老朋友不適用），
            # 之後才出現的新朋友預設「可用」
            cur.execute("""
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'users' AND column_name = 'trial_state'
            """)
            if not cur.fetchone():
                cur.execute("ALTER TABLE users ADD COLUMN trial_state TEXT NOT NULL DEFAULT 'used'")
                cur.execute("ALTER TABLE users ALTER COLUMN trial_state SET DEFAULT 'eligible'")
                log.info("Marked existing users as trial used")
            cur.execute(
                "UPDATE events e SET price = "
                + _config_int_sql("price", "e.group_id", DEFAULT_PRICE)
                + " WHERE e.price IS NULL"
            )

            # 會員方案：舊的年繳會員轉成今年的年繳（到 12/31）。
            # 舊版年繳會員的次數本來就不收費，所以一併把換算出來的金額歸零。
            if not _table_exists(cur, "members"):
                cur.execute("""
                    CREATE TABLE members (
                        group_id TEXT NOT NULL,
                        user_id TEXT NOT NULL,
                        name TEXT DEFAULT '',
                        plan TEXT NOT NULL,
                        start_date DATE NOT NULL,
                        end_date DATE NOT NULL,
                        reminded_before DATE,
                        reminded_last_day DATE,
                        PRIMARY KEY (group_id, user_id)
                    )
                """)
                year = today_tw().year
                cur.execute(
                    "INSERT INTO members (group_id, user_id, name, plan, start_date, end_date) "
                    "SELECT group_id, user_id, name, '年繳', %s, %s FROM yearly_members",
                    (date(year, 1, 1), date(year, 12, 31)),
                )
                cur.execute("""
                    UPDATE users u SET amount = 0 FROM yearly_members y
                    WHERE y.user_id = u.user_id AND y.group_id = u.group_id
                """)
                log.info("Created members table from yearly_members")

            # 活動改成不會自動結束：進行中的活動延長
            cur.execute("UPDATE events SET expires_at=%s WHERE expires_at > %s AND expires_at < %s",
                        (NO_EXPIRY, now_ts(), NO_EXPIRY))
            # 會員可以選擇開團時不要自動列入名單；added_at 用來判斷是不是活動中途才加入
            cur.execute("ALTER TABLE members ADD COLUMN IF NOT EXISTS "
                        "auto_join BOOLEAN NOT NULL DEFAULT TRUE")
            cur.execute("ALTER TABLE members ADD COLUMN IF NOT EXISTS "
                        "added_at INTEGER NOT NULL DEFAULT 0")

            cur.execute("DELETE FROM config WHERE key = ANY(%s)", (list(LEGACY_CONFIG_KEYS),))
            for key, value in (
                ("price", DEFAULT_PRICE),
                ("max_per_action", DEFAULT_MAX_PER_ACTION),
                ("fetch_interval", PROFILE_REFRESH_SECONDS),
                ("signup_limit", DEFAULT_SIGNUP_LIMIT),
            ):
                cur.execute(
                    "INSERT INTO config (group_id, key, value) VALUES ('default', %s, %s) "
                    "ON CONFLICT DO NOTHING",
                    (key, str(value)),
                )

            # 團長和管理員合併成「管理員」，每個社團一位（只做一次）：
            # 已經有團長的照舊；沒有團長、原本剛好只有一位管理員的，就由他擔任。
            # 舊的 group_admins 資料保留，但不再使用。
            if not _get_config_text(cur, "default", "admins_merged"):
                cur.execute(
                    "INSERT INTO config (group_id, key, value) "
                    "SELECT group_id, 'club_leader', MIN(user_id) FROM group_admins "
                    "WHERE user_id <> %s GROUP BY group_id HAVING COUNT(*) = 1 "
                    "ON CONFLICT DO NOTHING",
                    (ADMIN_ID or "",),
                )
                _set_config(cur, "default", "admins_merged", "1")
        _schema_ready = True
        log.info("Tables initialized successfully")
        return True
    except (DatabaseUnavailable, psycopg2.Error) as e:
        log.error("Init tables error: %s", e)
        return False


# ══════════════════════════════════════════════════════════════════
# 設定值
# ══════════════════════════════════════════════════════════════════

def _get_config_int(cur, group_id: str, key: str, fallback: int) -> int:
    cur.execute("SELECT " + _config_int_sql(key, "%s", fallback), (group_id,))
    row = cur.fetchone()
    return int(row[0]) if row else fallback


def _set_config(cur, group_id: str, key: str, value) -> None:
    cur.execute(
        "INSERT INTO config (group_id, key, value) VALUES (%s, %s, %s) "
        "ON CONFLICT (group_id, key) DO UPDATE SET value = EXCLUDED.value",
        (group_id, key, str(value)),
    )


def _get_config_text(cur, group_id: str, key: str) -> str | None:
    cur.execute("SELECT value FROM config WHERE group_id=%s AND key=%s", (group_id, key))
    row = cur.fetchone()
    return row[0] if row else None


def get_price(group_id: str) -> int:
    with db_cursor() as cur:
        return _get_config_int(cur, group_id, "price", DEFAULT_PRICE)


def set_price(group_id: str, price: int) -> None:
    """設定單價：從下一次開團開始適用，進行中的活動與之前的場次都不受影響。"""
    with db_cursor() as cur:
        _set_config(cur, group_id, "price", price)


def get_signup_limit(group_id: str) -> int:
    with db_cursor() as cur:
        return _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)


def get_max_per_action(group_id: str = "default") -> int:
    """單次最多 +幾（每個社團各自設定，沒設定就用預設值）。"""
    with db_cursor() as cur:
        return _max_per_action(cur, group_id)


def _max_per_action(cur, group_id: str) -> int:
    # 社團沒設定時沿用舊版的全域設定（"default"），升級後不會跑掉
    fallback = _get_config_int(cur, "default", "max_per_action", DEFAULT_MAX_PER_ACTION)
    return _get_config_int(cur, group_id, "max_per_action", fallback)


# ══════════════════════════════════════════════════════════════════
# 使用者與名稱
# ══════════════════════════════════════════════════════════════════

def get_group_id(event) -> str:
    source_type = event.source.type
    if source_type == "group":
        return event.source.group_id
    if source_type == "room":
        return event.source.room_id
    return "private_" + event.source.user_id


def add_user(user_id: str, group_id: str, name: str = "") -> None:
    with db_cursor() as cur:
        cur.execute(
            """
            INSERT INTO users (user_id, group_id, name, count, last_fetch)
            VALUES (%s, %s, %s, 0, 0)
            ON CONFLICT (user_id, group_id)
            DO UPDATE SET name = COALESCE(NULLIF(EXCLUDED.name, ''), users.name)
            """,
            (user_id, group_id, name),
        )


def update_user_name(user_id: str, group_id: str, name: str) -> None:
    """記下名稱與查詢時間（name 為空時只更新查詢時間）。"""
    with db_cursor() as cur:
        cur.execute(
            """
            INSERT INTO users (user_id, group_id, name, count, last_fetch)
            VALUES (%s, %s, %s, 0, %s)
            ON CONFLICT (user_id, group_id) DO UPDATE SET
                name = COALESCE(NULLIF(EXCLUDED.name, ''), users.name),
                last_fetch = EXCLUDED.last_fetch
            """,
            (user_id, group_id, name, now_ts()),
        )


def should_fetch_profile(user_id: str, group_id: str) -> bool:
    with db_cursor() as cur:
        cur.execute(
            "SELECT last_fetch FROM users WHERE user_id=%s AND group_id=%s",
            (user_id, group_id),
        )
        row = cur.fetchone()
        if not row or not row[0]:
            return True
        interval = _get_config_int(cur, "default", "fetch_interval", PROFILE_REFRESH_SECONDS)
        return now_ts() - row[0] > interval


def get_user_name(user_id: str, group_id: str) -> str:
    with db_cursor() as cur:
        cur.execute(
            "SELECT name FROM users WHERE user_id=%s AND group_id=%s", (user_id, group_id)
        )
        row = cur.fetchone()
    return row[0] if row and row[0] else user_id[-4:]


def get_user_by_name(name: str, group_id: str) -> str | None:
    with db_cursor() as cur:
        cur.execute(
            "SELECT user_id FROM users WHERE name=%s AND group_id=%s LIMIT 2", (name, group_id)
        )
        rows = cur.fetchall()
    return rows[0][0] if len(rows) == 1 else None  # 同名的分不出是誰，要用 @


def fetch_profile_name(user_id: str, group_id: str) -> str | None:
    """從 LINE 取得顯示名稱（群組成員 API 不需要加好友）。"""
    group_id = _chat_for(group_id) or group_id  # 臨時群組的成員要用那個群組查
    try:
        if group_id.startswith("private_"):
            profile = line_bot_api.get_profile(user_id)
        elif group_id.startswith("R"):
            profile = line_bot_api.get_room_member_profile(group_id, user_id)
        else:
            profile = line_bot_api.get_group_member_profile(group_id, user_id)
        if profile and profile.display_name:
            return profile.display_name
    except Exception as e:  # LINE API 失敗時改用資料庫裡的名稱
        log.warning("[NAME] %s -> %s", user_id[-4:], e)
    return None


def refresh_user_name(user_id: str, group_id: str, fallback: str = "") -> str:
    """需要時（超過一天沒更新）向 LINE 更新名稱，回傳目前可用的名稱。"""
    if should_fetch_profile(user_id, group_id):
        name = fetch_profile_name(user_id, group_id)
        if name:
            update_user_name(user_id, group_id, name)
            return name
        # 查不到也記下時間，避免每則訊息都重打 LINE API
        update_user_name(user_id, group_id, fallback)
    else:
        add_user(user_id, group_id, fallback)
    return get_user_name(user_id, group_id)


def resolve_display_name(user_id: str, group_id: str, stored: str | None) -> str:
    """名單、帳單用：沒有名稱時才向 LINE 查詢，查不到的一天內不再重查。"""
    if stored and stored != user_id[-4:]:
        return stored
    if not should_fetch_profile(user_id, group_id):
        return stored or user_id[-4:]
    name = fetch_profile_name(user_id, group_id)
    update_user_name(user_id, group_id, name or "")
    return name or stored or user_id[-4:]


def fmt_name(name: str) -> str:
    """顯示名稱：不加 @（文字裡的 @ 不會真的通知人，加了反而不整齊）。"""
    return name


# ══════════════════════════════════════════════════════════════════
# 權限
# ══════════════════════════════════════════════════════════════════

def is_super_admin(user_id: str) -> bool:
    return bool(ADMIN_ID) and user_id == ADMIN_ID


def get_leader(group_id: str) -> str | None:
    """社團的管理員（每個社團最多一位）。"""
    with db_cursor() as cur:
        return _get_config_text(cur, group_id, "club_leader")


def led_clubs(user_id: str) -> list[str]:
    """這個人擔任管理員的社團。"""
    with db_cursor() as cur:
        cur.execute("SELECT group_id FROM config WHERE key='club_leader' AND value=%s "
                    "ORDER BY group_id", (user_id,))
        return [r[0] for r in cur.fetchall()]


def is_leader(user_id: str, group_id: str) -> bool:
    return bool(user_id) and get_leader(group_id) == user_id


def is_owner(user_id: str, group_id: str) -> bool:
    """在這個社團擁有最高權限：超級管理員或社團管理員。"""
    return is_super_admin(user_id) or is_leader(user_id, group_id)


def set_leader(group_id: str, user_id: str) -> str | None:
    """設定管理員（原本的就卸任）。回傳原本的管理員。"""
    with db_cursor() as cur:
        previous = _get_config_text(cur, group_id, "club_leader")
        _set_config(cur, group_id, "club_leader", user_id)
    return previous


def remove_leader(group_id: str) -> bool:
    with db_cursor() as cur:
        cur.execute("DELETE FROM config WHERE group_id=%s AND key='club_leader'", (group_id,))
        return cur.rowcount > 0


# ══════════════════════════════════════════════════════════════════
# 會員（季繳／半年繳／年繳）
# ══════════════════════════════════════════════════════════════════

def month_end(d: date) -> date:
    nxt = date(d.year + 1, 1, 1) if d.month == 12 else date(d.year, d.month + 1, 1)
    return nxt - timedelta(days=1)


def add_months(d: date, n: int) -> date:
    """d 所在月份往後 n 個月的 1 號。"""
    index = d.year * 12 + (d.month - 1) + n
    return date(index // 12, index % 12 + 1, 1)


def membership_period(plan: str, current_end: date | None, today: date,
                      year: int | None = None) -> tuple[date, date] | None:
    """計算這次繳費的期間。

    - 還是會員時從原到期的下個月接著算，否則從當月開始
    - 指定年份時，最早從該年 1 月開始
    - 年繳到當年 12 月底；季繳 3 個月、半年繳 6 個月，最晚也只到當年 12 月底
    回傳 None 表示指定的年份已經被涵蓋，不需要再繳。
    """
    renewing = bool(current_end and current_end >= today)
    if renewing:
        start = add_months(current_end, 1)
    else:
        start = today.replace(day=1)
    if year is not None:
        start = max(start, date(year, 1, 1))
        if start.year != year:
            return None
    year_end = date(start.year, 12, 31)
    if plan == "年繳":
        if not renewing:
            start = date(start.year, 1, 1)  # 新加入的年繳就是當年 1～12 月
        end = year_end
    else:
        end = min(month_end(add_months(start, PLAN_MONTHS[plan] - 1)), year_end)
    return start, end


@dataclass
class MemberResult:
    status: str  # ok / limit / covered
    start: date | None = None
    end: date | None = None
    renewed: bool = False
    count: int = 0
    limit: int = 0


def _member_count(cur, group_id: str, today: date) -> int:
    cur.execute(
        "SELECT COUNT(*) FROM members WHERE group_id=%s AND end_date >= %s", (group_id, today)
    )
    return int(cur.fetchone()[0])


def add_member(group_id: str, user_id: str, name: str, plan: str,
               year: int | None = None) -> MemberResult:
    today = today_tw()
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        cur.execute(
            "SELECT start_date, end_date FROM members WHERE group_id=%s AND user_id=%s",
            (group_id, user_id),
        )
        row = cur.fetchone()
        active = row is not None and row[1] >= today
        if not active:
            count = _member_count(cur, group_id, today)
            limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
            if count >= limit:
                return MemberResult("limit", count=count, limit=limit)
        period = membership_period(plan, row[1] if active else None, today, year)
        if period is None:
            return MemberResult("covered", end=row[1])
        start, end = period
        _record_member_fee(cur, group_id, user_id, name, plan, start, end)
        if active:
            cur.execute(
                "UPDATE members SET plan=%s, end_date=%s, name=%s "
                "WHERE group_id=%s AND user_id=%s",
                (plan, end, name, group_id, user_id),
            )
            return MemberResult("ok", start=start, end=end, renewed=True)
        cur.execute(
            """
            INSERT INTO members (group_id, user_id, name, plan, start_date, end_date, added_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (group_id, user_id) DO UPDATE SET
                name = EXCLUDED.name, plan = EXCLUDED.plan,
                start_date = EXCLUDED.start_date, end_date = EXCLUDED.end_date,
                reminded_before = NULL, reminded_last_day = NULL, added_at = EXCLUDED.added_at
            """,
            (group_id, user_id, name, plan, start, end, now_ts()),
        )
        return MemberResult("ok", start=start, end=end)


def set_auto_join(group_id: str, user_id: str, enabled: bool) -> bool:
    """會員開團時要不要自動列入名單。不是會員回傳 False。"""
    with db_cursor() as cur:
        cur.execute(
            "UPDATE members SET auto_join=%s WHERE group_id=%s AND user_id=%s AND end_date >= %s",
            (enabled, group_id, user_id, today_tw()),
        )
        return cur.rowcount > 0


def remove_member(group_id: str, user_id: str) -> int | None:
    """移出會員。不是會員回傳 None，否則回傳退回經費的會費（今天才加入的才退）。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        cur.execute("DELETE FROM members WHERE group_id=%s AND user_id=%s", (group_id, user_id))
        if cur.rowcount == 0:
            return None
        return _revert_member_fee_today(cur, group_id, user_id)


def remove_all_members(group_id: str) -> int:
    with db_cursor() as cur:
        cur.execute("DELETE FROM members WHERE group_id=%s", (group_id,))
        return cur.rowcount


def get_members(group_id: str) -> list[tuple[str, str, str, date, date, bool]]:
    """有效或尚未開始的會員：(user_id, name, plan, start, end, auto_join)。"""
    with db_cursor() as cur:
        cur.execute(
            """
            SELECT m.user_id, COALESCE(NULLIF(u.name, ''), m.name), m.plan,
                   m.start_date, m.end_date, m.auto_join
            FROM members m
            LEFT JOIN users u ON u.user_id = m.user_id AND u.group_id = m.group_id
            WHERE m.group_id = %s AND m.end_date >= %s
            ORDER BY m.end_date, m.start_date
            """,
            (group_id, today_tw()),
        )
        return cur.fetchall()


def get_membership(user_id: str, group_id: str) -> tuple[str, date, date] | None:
    """目前有效的會員資格：(plan, start, end)。"""
    today = today_tw()
    with db_cursor() as cur:
        cur.execute(
            "SELECT plan, start_date, end_date FROM members WHERE group_id=%s AND user_id=%s "
            "AND start_date <= %s AND end_date >= %s",
            (group_id, user_id, today, today),
        )
        return cur.fetchone()


def fmt_period(start: date, end: date) -> str:
    return f"{start:%Y/%m}～{end:%Y/%m}（{end:%m/%d} 到期）"


# ══════════════════════════════════════════════════════════════════
# 帳務：開團、報名、扣次數、候補
# ══════════════════════════════════════════════════════════════════

@dataclass
class SignupResult:
    # ok / no_event / full / waitlisted / waitlist_full / already_waitlisted /
    # left_waitlist / not_signed_up / insufficient / active
    status: str
    total: int = 0
    limit: int = 0
    first_signup: bool = False
    user_count: int = 0
    remaining_hours: int = 0
    position: int = 0
    promoted: list[tuple[str, str]] = field(default_factory=list)
    members: list[tuple[str, str]] = field(default_factory=list)
    opener_waitlisted: bool = False
    trial: bool = False  # 這次用了第一次零打免費
    venue: str = ""


def _paid_units(count: int, self_free: bool) -> int:
    """要收費的人次：會員本人或第一次零打的本人那一位免費，其餘照單價。"""
    return max(count - (1 if self_free and count >= 1 else 0), 0)


def _active_event(cur, group_id: str, now: int, chat: str | None = None) -> tuple[int, int] | None:
    """回傳進行中活動的 (expires_at, price)，沒有就回傳 None。

    group_id 是社團（帳目、設定所在的群組），chat 是實際開團的群組（預設同社團）。
    """
    cur.execute("SELECT expires_at, price FROM events WHERE group_id=%s", (chat or group_id,))
    row = cur.fetchone()
    if not row or row[0] <= now:
        return None
    price = row[1] if row[1] is not None else _get_config_int(
        cur, group_id, "price", DEFAULT_PRICE
    )
    return row[0], price


def _event_total(cur, group_id: str) -> int:
    """本次報名總人數。呼叫前要先確認活動進行中（過期活動的名單要等清理才刪）。"""
    cur.execute("SELECT COALESCE(SUM(count), 0) FROM signups WHERE group_id=%s", (group_id,))
    return int(cur.fetchone()[0])


def _charge(cur, user_id: str, group_id: str, name: str, count_delta: int,
            amount_delta: int) -> None:
    """記帳：累積次數與應繳金額（最低到 0）。"""
    cur.execute(
        """
        INSERT INTO users (user_id, group_id, name, count, amount, last_fetch)
        VALUES (%s, %s, %s, GREATEST(%s, 0), GREATEST(%s, 0), 0)
        ON CONFLICT (user_id, group_id) DO UPDATE SET
            count = GREATEST(users.count + %s, 0),
            amount = GREATEST(users.amount + %s, 0),
            name = COALESCE(NULLIF(EXCLUDED.name, ''), users.name)
        """,
        (user_id, group_id, name, count_delta, amount_delta, count_delta, amount_delta),
    )


def _use_trial(cur, group_id: str, user_id: str, name: str, source: str) -> tuple[bool, bool]:
    """本人第一次參加：把資格記為用過。自己 +1 或候補遞補才免費，管理員代報不免費。

    回傳 (這次用掉了資格, 這次免費)。
    """
    cur.execute(
        "SELECT trial_state FROM users WHERE user_id=%s AND group_id=%s", (user_id, group_id)
    )
    row = cur.fetchone()
    if row is not None and row[0] != "eligible":
        return False, False
    # 在任何一個社團打過就不算第一次（私訊不算社團）
    cur.execute(
        "SELECT 1 FROM users WHERE user_id=%s AND group_id <> %s AND trial_state='used' "
        "AND left(group_id, 8) <> 'private_' LIMIT 1", (user_id, group_id)
    )
    played_elsewhere = cur.fetchone() is not None
    cur.execute(
        """
        INSERT INTO users (user_id, group_id, name, count, last_fetch, trial_state)
        VALUES (%s, %s, %s, 0, 0, 'used')
        ON CONFLICT (user_id, group_id) DO UPDATE SET trial_state = 'used'
        """,
        (user_id, group_id, name),
    )
    if played_elsewhere:
        return False, False
    return True, source in ("self", "waitlist")


def _member_slot_eligible(cur, group_id: str, user_id: str, chat: str | None = None) -> bool:
    """這一場開團前就是有效會員、而且場地不是「只收零打」：本人免費。"""
    cur.execute("SELECT started_at, venue FROM events WHERE group_id=%s", (chat or group_id,))
    event = cur.fetchone()
    if not event:
        return False
    started_at, venue_name = event
    if venue_name:
        venue = _get_venue(cur, group_id, venue_name)
        if venue and not venue.members_included:
            return False
    today = today_tw()
    cur.execute(
        "SELECT 1 FROM members WHERE group_id=%s AND user_id=%s AND start_date <= %s "
        "AND end_date >= %s AND added_at < %s",
        (group_id, user_id, today, today, started_at),
    )
    return cur.fetchone() is not None


def _consume_trial_silently(cur, group_id: str, user_id: str) -> bool:
    """會員參加也算用過第一次（會員本來就免費，不另外標示）。"""
    cur.execute(
        "UPDATE users SET trial_state='used' WHERE user_id=%s AND group_id=%s "
        "AND trial_state='eligible'",
        (user_id, group_id),
    )
    return cur.rowcount > 0


def _add_units(cur, group_id: str, user_id: str, name: str, n: int, price: int,
               source: str = "self", chat: str | None = None) -> tuple[int, bool]:
    """把某人在名單上的人數 +n 並記帳，回傳 (加完後的人數, 是否用了第一次免費)。

    source：self（自己報名）、waitlist（候補遞補）、admin（管理員代報）。
    名單在 chat（實際開團的群組），帳記在 group_id（社團）。
    """
    ek = chat or group_id
    cur.execute(
        "SELECT count, member_slot, trial_slot FROM signups WHERE user_id=%s AND group_id=%s",
        (user_id, ek),
    )
    row = cur.fetchone()
    current, slot, trial = (row[0] or 0, row[1], row[2]) if row else (0, False, False)
    new = current + n
    used_trial = False
    if row is None:
        slot = _member_slot_eligible(cur, group_id, user_id, ek)
        if slot:
            # 選擇不自動報名的會員自己 +1：本人一樣免費
            consumed = _consume_trial_silently(cur, group_id, user_id)
        else:
            consumed, used_trial = _use_trial(cur, group_id, user_id, name, source)
        trial = used_trial
        cur.execute(
            "INSERT INTO signups (user_id, group_id, name, count, signup_time, trial_slot, "
            "trial_consumed, member_slot) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (user_id, ek, name, new, now_ts(), trial, consumed, slot),
        )
    elif current == 0:
        # 會員讓出名額後再回來：排到名單最後
        cur.execute(
            "UPDATE signups SET count=%s, seq=nextval(pg_get_serial_sequence('signups','seq')) "
            "WHERE user_id=%s AND group_id=%s",
            (new, user_id, ek),
        )
    else:
        cur.execute(
            "UPDATE signups SET count=%s WHERE user_id=%s AND group_id=%s",
            (new, user_id, ek),
        )
    free = slot or trial
    paid = _paid_units(new, free) - _paid_units(current, free)
    _charge(cur, user_id, group_id, name, n, paid * price)
    return new, used_trial


def _promote_waitlist(cur, group_id: str, price: int, limit: int,
                      chat: str | None = None) -> list[tuple[str, str]]:
    """有空位就依序讓候補遞補。"""
    ek = chat or group_id
    promoted = []
    total = _event_total(cur, ek)
    while total < limit:
        cur.execute(
            "DELETE FROM waitlist WHERE ctid = (SELECT ctid FROM waitlist WHERE group_id=%s "
            "ORDER BY seq LIMIT 1) RETURNING user_id, name",
            (ek,),
        )
        row = cur.fetchone()
        if not row:
            break
        _add_units(cur, group_id, row[0], row[1], 1, price, source="waitlist", chat=ek)
        promoted.append((row[0], row[1]))
        total += 1
    return promoted


def _waitlist_position(cur, group_id: str, user_id: str) -> int:
    cur.execute(
        "SELECT user_id FROM waitlist WHERE group_id=%s ORDER BY seq", (group_id,)
    )
    ids = [r[0] for r in cur.fetchall()]
    return ids.index(user_id) + 1 if user_id in ids else 0


def open_event(group_id: str, user_id: str, name: str,
               venue_name: str | None = None, chat: str | None = None) -> SignupResult:
    """開團：有效會員自動上名單（免費）；開團者不是會員就報名 1 人，額滿則進候補。

    指定場地時套用該場地的零打價；設定「只收零打」的場地，會員不會自動上名單。
    沒指定就沿用上次的場地。綁定到社團的臨時群組（chat 不是社團本身）一律不自動列入會員。
    """
    ek = chat or _chat_for(group_id) or group_id
    linked = ek != group_id
    now = now_ts()
    today = today_tw()
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        # 先確認場地沒問題，再問要不要結束上一場（避免上一場結束了、新的卻開不成）
        venue = None
        if venue_name:
            venue = _get_venue(cur, group_id, venue_name)
            if venue is None:
                return SignupResult("no_venue", venue=venue_name)
        else:
            current = _get_config_text(cur, group_id, "current_venue")
            venue = _get_venue(cur, group_id, current) if current else None
            if venue is None:
                cur.execute("SELECT 1 FROM venues WHERE group_id=%s LIMIT 1", (group_id,))
                if cur.fetchone():
                    # 有設定場地、但不知道這次在哪打：請對方寫上場地名稱，避免場地費扣錯
                    return SignupResult("need_venue")
        if _active_event(cur, group_id, now, ek):
            cur.execute("SELECT started_at FROM events WHERE group_id=%s", (ek,))
            return SignupResult("active", remaining_hours=0, position=cur.fetchone()[0])
        if venue_name:
            _set_config(cur, group_id, "current_venue", venue.name)
        price = _get_config_int(cur, group_id, "price", DEFAULT_PRICE)
        if venue and venue.casual_price is not None:
            price = venue.casual_price
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        _finish_event(cur, group_id, ek)  # 上一場還沒結算的話先結算
        cur.execute(
            "INSERT INTO events (group_id, started_at, expires_at, price, venue, club_id) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (ek, now, NO_EXPIRY, price, venue.name if venue else "", group_id),
        )
        cur.execute(
            """
            INSERT INTO event_ledger (group_id, started_at, event_date, venue, court_fee,
                                      ball_price_cents, subsidy_share, chat_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (group_id, now, today, venue.name if venue else "",
             venue.court_fee if venue else 0,
             _get_config_int(cur, group_id, "ball_price_cents", 0),
             venue.subsidy_share if venue else 0, ek),
        )
        cur.execute(
            """
            SELECT m.user_id, COALESCE(NULLIF(u.name, ''), m.name)
            FROM members m
            LEFT JOIN users u ON u.user_id = m.user_id AND u.group_id = m.group_id
            WHERE m.group_id = %s AND m.start_date <= %s AND m.end_date >= %s AND m.auto_join
            ORDER BY m.start_date, m.user_id
            """,
            (group_id, today, today),
        )
        auto_members = not linked and (venue is None or venue.members_included)
        members = cur.fetchall() if auto_members else []
        for uid, mname in members:
            cur.execute(
                "INSERT INTO signups (user_id, group_id, name, count, signup_time, member_slot) "
                "VALUES (%s, %s, %s, 1, %s, TRUE)",
                (uid, ek, mname or "", now),
            )
            _charge(cur, uid, group_id, mname or "", 1, 0)
            if _consume_trial_silently(cur, group_id, uid):
                cur.execute(
                    "UPDATE signups SET trial_consumed=TRUE WHERE user_id=%s AND group_id=%s",
                    (uid, ek),
                )
        result = SignupResult("ok", limit=limit, members=members, first_signup=True,
                              venue=venue.name if venue else "")
        if user_id not in {m[0] for m in members}:
            if len(members) < limit:
                _, result.trial = _add_units(cur, group_id, user_id, name, 1, price, chat=ek)
            else:
                cur.execute(
                    "INSERT INTO waitlist (group_id, user_id, name) VALUES (%s, %s, %s)",
                    (ek, user_id, name),
                )
                result.opener_waitlisted = True
        result.total = _event_total(cur, ek)
        return result


def add_signup(group_id: str, user_id: str, name: str, n: int,
               by_admin: bool = False, chat: str | None = None) -> SignupResult:
    """報名 +n。人數不夠時：本來不在名單上的人 +1 可以進候補（最多 2 位）。"""
    ek = chat or _chat_for(group_id) or group_id
    now = now_ts()
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        active = _active_event(cur, group_id, now, ek)
        if not active:
            return SignupResult("no_event")
        price = active[1]
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        total = _event_total(cur, ek)
        cur.execute(
            "SELECT count FROM signups WHERE user_id=%s AND group_id=%s", (user_id, ek)
        )
        row = cur.fetchone()
        current = row[0] if row else 0
        if total + n > limit:
            if n != 1 or current > 0:
                return SignupResult("full", total=total, limit=limit)
            position = _waitlist_position(cur, ek, user_id)
            if position:
                return SignupResult("already_waitlisted", total=total, limit=limit,
                                    position=position)
            cur.execute("SELECT COUNT(*) FROM waitlist WHERE group_id=%s", (ek,))
            if cur.fetchone()[0] >= WAITLIST_SIZE:
                return SignupResult("waitlist_full", total=total, limit=limit)
            cur.execute(
                "INSERT INTO waitlist (group_id, user_id, name) VALUES (%s, %s, %s)",
                (ek, user_id, name),
            )
            return SignupResult("waitlisted", total=total, limit=limit,
                                position=_waitlist_position(cur, ek, user_id))
        cur.execute("DELETE FROM waitlist WHERE group_id=%s AND user_id=%s", (ek, user_id))
        new, trial = _add_units(cur, group_id, user_id, name, n, price,
                                source="admin" if by_admin else "self", chat=ek)
        return SignupResult("ok", total=total + n, limit=limit,
                            first_signup=current == 0, user_count=new, trial=trial)


def remove_signup(group_id: str, user_id: str, n: int, chat: str | None = None) -> SignupResult:
    """扣次數 -n。候補的人 -1 就退出候補；有空位時候補自動遞補。"""
    ek = chat or _chat_for(group_id) or group_id
    now = now_ts()
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        active = _active_event(cur, group_id, now, ek)
        if not active:
            return SignupResult("no_event")
        price = active[1]
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        cur.execute(
            "SELECT count, member_slot, trial_slot, trial_consumed FROM signups "
            "WHERE user_id=%s AND group_id=%s",
            (user_id, ek),
        )
        row = cur.fetchone()
        current, slot, trial, consumed = (
            (row[0] or 0, row[1], row[2], row[3]) if row else (0, False, False, False))
        if current == 0:
            cur.execute(
                "DELETE FROM waitlist WHERE group_id=%s AND user_id=%s", (ek, user_id)
            )
            if cur.rowcount:
                return SignupResult("left_waitlist", total=_event_total(cur, ek), limit=limit)
            return SignupResult("not_signed_up")
        if n > current:
            return SignupResult("insufficient", user_count=current)
        new = current - n
        if new == 0 and not slot:
            cur.execute(
                "DELETE FROM signups WHERE user_id=%s AND group_id=%s", (user_id, ek)
            )
        else:
            # 會員讓出名額時保留這一列，之後 +1 回來仍算本人（免費）
            cur.execute(
                "UPDATE signups SET count=%s WHERE user_id=%s AND group_id=%s",
                (new, user_id, ek),
            )
        free = slot or trial
        paid = _paid_units(new, free) - _paid_units(current, free)
        _charge(cur, user_id, group_id, "", -n, paid * price)
        if new == 0 and consumed and not slot:
            # 第一次報名後又取消（包括管理員代報的）：第一次免費的資格退回
            cur.execute(
                "UPDATE users SET trial_state='eligible' WHERE user_id=%s AND group_id=%s",
                (user_id, group_id),
            )
        promoted = _promote_waitlist(cur, group_id, price, limit, ek)
        return SignupResult("ok", total=_event_total(cur, ek), limit=limit,
                            user_count=new, promoted=promoted)


@dataclass
class LimitResult:
    status: str  # ok / below_members
    members: int = 0
    promoted: list[tuple[str, str]] = field(default_factory=list)


def set_signup_limit(group_id: str, limit: int) -> LimitResult:
    """上限不能低於會員人數；調高時候補自動遞補（社團底下每個群組的活動都會檢查）。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        members = _member_count(cur, group_id, today_tw())
        if limit < members:
            return LimitResult("below_members", members=members)
        _set_config(cur, group_id, "signup_limit", limit)
        promoted = []
        cur.execute("SELECT group_id FROM events WHERE club_id=%s", (group_id,))
        for (ek,) in cur.fetchall():
            active = _active_event(cur, group_id, now_ts(), ek)
            if active:
                promoted += _promote_waitlist(cur, group_id, active[1], limit, ek)
        return LimitResult("ok", members=members, promoted=promoted)


def club_has_active_event(group_id: str) -> bool:
    """社團或它的臨時群組有沒有進行中的活動。"""
    with db_cursor() as cur:
        cur.execute("SELECT 1 FROM events WHERE COALESCE(club_id, group_id)=%s "
                    "AND expires_at > %s LIMIT 1", (group_id, now_ts()))
        return cur.fetchone() is not None


def is_event_active(group_id: str, chat: str | None = None) -> bool:
    with db_cursor() as cur:
        return _active_event(cur, group_id, now_ts(), chat or _chat_for(group_id)) is not None


def _finish_event(cur, group_id: str, chat: str | None = None) -> bool:
    """結束一場：記下出席、從社團經費扣場地費，再清掉名單。
    回傳 False 表示這場沒有場地、沒扣到場地費。"""
    _record_attendance(cur, group_id, chat)
    charged = _charge_court_fee(cur, group_id, chat)
    _finalize_ledger(cur, group_id, chat)
    _clear_event(cur, chat or group_id)
    return charged


def _clear_event(cur, group_id: str) -> None:
    for table in ("signups", "waitlist", "events"):  # 表名是常數
        cur.execute(f"DELETE FROM {table} WHERE group_id=%s", (group_id,))


def _record_attendance(cur, group_id: str, chat: str | None = None) -> int:
    """活動結束時記下名單上的人（只算本人，帶來的朋友不算）。回傳記錄人數。"""
    ek = chat or group_id
    cur.execute("SELECT started_at FROM events WHERE group_id=%s", (ek,))
    row = cur.fetchone()
    if not row:
        return 0
    event_date = datetime.fromtimestamp(row[0], TW).date()
    cur.execute(
        """
        INSERT INTO attendance (group_id, event_started_at, event_date, user_id, name)
        SELECT %s, %s, %s, s.user_id, COALESCE(NULLIF(u.name, ''), s.name)
        FROM signups s
        LEFT JOIN users u ON u.user_id = s.user_id AND u.group_id = %s
        WHERE s.group_id = %s AND s.count > 0
        ON CONFLICT DO NOTHING
        """,
        (group_id, row[0], event_date, group_id, ek),
    )
    return cur.rowcount


def end_event(group_id: str, chat: str | None = None) -> bool:
    """提早結束活動。帳目保留，記下出席，清掉本次名單與候補。"""
    return _end_event(group_id, chat) is not None


def _end_event(group_id: str, chat: str | None = None) -> bool | None:
    """結束活動。沒有進行中的活動回傳 None，否則回傳有沒有扣到場地費。"""
    chat = chat or _chat_for(group_id)
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        if not _active_event(cur, group_id, now_ts(), chat):
            return None
        return _finish_event(cur, group_id, chat)


@dataclass
class CancelResult:
    participants: list[tuple[str, str]]
    waitlisted: list[tuple[str, str]]


def cancel_event(group_id: str, chat: str | None = None) -> CancelResult | None:
    """取消進行中的活動：退回本場所有人的次數與費用、第一次免費資格；不記出席。"""
    ek = chat or _chat_for(group_id) or group_id
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        active = _active_event(cur, group_id, now_ts(), ek)
        if not active:
            return None
        price = active[1]
        cur.execute(
            """
            SELECT s.user_id, COALESCE(NULLIF(u.name, ''), s.name), s.count, s.member_slot,
                   s.trial_slot, s.trial_consumed
            FROM signups s
            LEFT JOIN users u ON u.user_id = s.user_id AND u.group_id = %s
            WHERE s.group_id = %s ORDER BY s.seq
            """,
            (group_id, ek),
        )
        participants = []
        for uid, name, count, slot, trial, consumed in cur.fetchall():
            if count > 0:
                paid = _paid_units(count, slot or trial)
                _charge(cur, uid, group_id, "", -count, -paid * price)
                participants.append((uid, name or ""))
            if consumed:
                cur.execute(
                    "UPDATE users SET trial_state='eligible' WHERE user_id=%s AND group_id=%s",
                    (uid, group_id),
                )
        cur.execute(
            """
            SELECT w.user_id, COALESCE(NULLIF(u.name, ''), w.name) FROM waitlist w
            LEFT JOIN users u ON u.user_id = w.user_id AND u.group_id = %s
            WHERE w.group_id = %s ORDER BY w.seq
            """,
            (group_id, ek),
        )
        waitlisted = cur.fetchall()
        # 取消的場次不算收支
        cur.execute(
            "DELETE FROM event_ledger WHERE group_id=%s AND started_at = "
            "(SELECT started_at FROM events WHERE group_id=%s)",
            (group_id, ek),
        )
        _clear_event(cur, ek)
        return CancelResult(participants, waitlisted)


# ══════════════════════════════════════════════════════════════════
# 出席統計
# ══════════════════════════════════════════════════════════════════

def attendance_ranking(group_id: str, start: date, end: date) -> tuple[int, list[tuple[str, str, int]]]:
    """期間內的 (場數, [(user_id, 名稱, 出席場數)])，依場數排序。"""
    with db_cursor() as cur:
        cur.execute(
            "SELECT COUNT(DISTINCT event_started_at) FROM attendance "
            "WHERE group_id=%s AND event_date BETWEEN %s AND %s",
            (group_id, start, end),
        )
        events = int(cur.fetchone()[0])
        cur.execute(
            """
            SELECT a.user_id, MAX(COALESCE(NULLIF(u.name, ''), a.name)), COUNT(*)
            FROM attendance a
            LEFT JOIN users u ON u.user_id = a.user_id AND u.group_id = a.group_id
            WHERE a.group_id = %s AND a.event_date BETWEEN %s AND %s
            GROUP BY a.user_id
            ORDER BY COUNT(*) DESC, MAX(COALESCE(NULLIF(u.name, ''), a.name))
            """,
            (group_id, start, end),
        )
        return events, cur.fetchall()


def build_attendance_message(group_id: str, year: int | None = None) -> str:
    today = today_tw()
    if year is None:
        start, end = today.replace(day=1), month_end(today)
        title = f"{today.year} 年 {today.month} 月"
    else:
        start, end = date(year, 1, 1), date(year, 12, 31)
        title = f"{year} 年"
    events, rows = attendance_ranking(group_id, start, end)
    if not rows:
        return f"📊 {title}還沒有出席紀錄"
    lines = [f"📊 {title}出席排行（共 {events} 場）", ""]
    medals = {1: "🥇", 2: "🥈", 3: "🥉"}
    rank, previous = 0, None
    for position, (uid, name, count) in enumerate(rows, 1):
        if count != previous:
            rank, previous = position, count
        name = resolve_display_name(uid, group_id, name)
        lines.append(f"{medals.get(rank, f'{rank}.')} {fmt_name(name)} {count} 場")
    return "\n".join(lines)


def build_my_attendance(user_id: str, user_name: str, group_id: str) -> str:
    today = today_tw()
    year_events, year_rows = attendance_ranking(group_id, date(today.year, 1, 1), today)
    month_events, month_rows = attendance_ranking(group_id, today.replace(day=1), today)
    mine_year = next((c for uid, _, c in year_rows if uid == user_id), 0)
    mine_month = next((c for uid, _, c in month_rows if uid == user_id), 0)
    return (f"📊 {fmt_name(user_name)} 的出席\n"
            f"今年：{mine_year} 場（共 {year_events} 場）\n"
            f"本月：{mine_month} 場（共 {month_events} 場）")


# ══════════════════════════════════════════════════════════════════
# 場地、每場紀錄、社團經費（超級管理員和管理員在私訊或帳務群組裡看）
# ══════════════════════════════════════════════════════════════════

@dataclass
class Venue:
    name: str
    court_fee: int
    casual_price: int | None
    subsidy_yearly: int
    sessions_per_year: int
    members_included: bool

    @property
    def subsidy_share(self) -> int:
        """補助平均攤到每一場。"""
        if not self.subsidy_yearly or self.sessions_per_year <= 0:
            return 0
        return round(self.subsidy_yearly / self.sessions_per_year)


_VENUE_COLUMNS = ("name, court_fee, casual_price, subsidy_yearly, sessions_per_year, "
                  "members_included")


def _get_venue(cur, group_id: str, name: str) -> Venue | None:
    cur.execute(f"SELECT {_VENUE_COLUMNS} FROM venues WHERE group_id=%s AND name=%s",
                (group_id, name))
    row = cur.fetchone()
    return Venue(*row) if row else None


def get_venues(group_id: str) -> list[Venue]:
    with db_cursor() as cur:
        cur.execute(f"SELECT {_VENUE_COLUMNS} FROM venues WHERE group_id=%s ORDER BY name",
                    (group_id,))
        return [Venue(*r) for r in cur.fetchall()]


def save_venue(group_id: str, name: str, **changes) -> Venue:
    """新增或修改場地，沒給的欄位維持原值。"""
    with db_cursor(transaction=True) as cur:
        current = _get_venue(cur, group_id, name) or Venue(name, 0, None, 0, 52, True)
        for key, value in changes.items():
            if value is not None:
                setattr(current, key, value)
        cur.execute(
            """
            INSERT INTO venues (group_id, name, court_fee, casual_price, subsidy_yearly,
                                sessions_per_year, members_included)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (group_id, name) DO UPDATE SET
                court_fee = EXCLUDED.court_fee, casual_price = EXCLUDED.casual_price,
                subsidy_yearly = EXCLUDED.subsidy_yearly,
                sessions_per_year = EXCLUDED.sessions_per_year,
                members_included = EXCLUDED.members_included
            """,
            (group_id, name, current.court_fee, current.casual_price, current.subsidy_yearly,
             current.sessions_per_year, current.members_included),
        )
        return current


def delete_venue(group_id: str, name: str) -> bool:
    with db_cursor() as cur:
        cur.execute("DELETE FROM venues WHERE group_id=%s AND name=%s", (group_id, name))
        return cur.rowcount > 0


def _months_between(start: date, end: date) -> int:
    return (end.year * 12 + end.month) - (start.year * 12 + start.month) + 1


def _record_member_fee(cur, group_id: str, user_id: str, name: str, plan: str,
                       start: date, end: date) -> None:
    """會員加入或續約時，按方案價格把會費記進社團經費。"""
    fee = _get_config_int(cur, group_id, PLAN_FEE_KEYS[plan], 0)
    if fee > 0:
        _add_fund(cur, group_id, fee, "會費", f"{plan} {name}", ref_user=user_id)


def _member_session_values(cur, group_id: str, user_ids: list[str],
                           sessions_per_year: int) -> int:
    """在場會員的會費分攤：會費 ÷ 會員期間內預計的場數。"""
    if not user_ids:
        return 0
    cur.execute(
        "SELECT plan, start_date, end_date FROM members WHERE group_id=%s AND user_id = ANY(%s)",
        (group_id, user_ids),
    )
    total = 0.0
    for plan, start, end in cur.fetchall():
        fee = _get_config_int(cur, group_id, PLAN_FEE_KEYS.get(plan, "fee_year"), 0)
        sessions = _months_between(start, end) * sessions_per_year / 12
        if fee and sessions > 0:
            total += fee / sessions
    return round(total)


def _event_summary(cur, group_id: str, chat: str | None = None) -> dict | None:
    """目前這一場（chat 群組進行中的那場）的收入與人數。"""
    ek = chat or group_id
    cur.execute("SELECT started_at, price, venue FROM events WHERE group_id=%s", (ek,))
    event = cur.fetchone()
    if not event:
        return None
    started_at, price, venue_name = event
    price = price if price is not None else _get_config_int(cur, group_id, "price", DEFAULT_PRICE)
    venue = _get_venue(cur, group_id, venue_name) if venue_name else None
    cur.execute(
        "SELECT user_id, count, member_slot, trial_slot FROM signups WHERE group_id=%s",
        (ek,),
    )
    rows = cur.fetchall()
    casual_units = sum(_paid_units(c, slot or trial) for _, c, slot, trial in rows)
    present_members = [uid for uid, c, slot, _ in rows if slot and c > 0]
    return {
        "started_at": started_at,
        "casual_units": casual_units,
        "casual_income": casual_units * price,
        "headcount": sum(c for _, c, _, _ in rows),
        "member_count": len(present_members),
        "member_share": _member_session_values(
            cur, group_id, present_members, venue.sessions_per_year if venue else 52),
    }


def _finalize_ledger(cur, group_id: str, chat: str | None = None) -> None:
    """活動結束時把本場收入與人數存進 event_ledger（記在社團底下）。"""
    summary = _event_summary(cur, group_id, chat)
    if summary is None:
        return
    event_date = datetime.fromtimestamp(summary["started_at"], TW).date()
    cur.execute(
        """
        INSERT INTO event_ledger (group_id, started_at, event_date, casual_income,
                                  casual_units, headcount, member_count, member_share,
                                  finalized, chat_id)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, TRUE, %s)
        ON CONFLICT (group_id, started_at) DO UPDATE SET
            casual_income = EXCLUDED.casual_income, casual_units = EXCLUDED.casual_units,
            headcount = EXCLUDED.headcount, member_count = EXCLUDED.member_count,
            member_share = EXCLUDED.member_share, finalized = TRUE
        """,
        (group_id, summary["started_at"], event_date, summary["casual_income"],
         summary["casual_units"], summary["headcount"], summary["member_count"],
         summary["member_share"], chat or group_id),
    )


def set_plan_fee(group_id: str, plan: str, fee: int) -> None:
    with db_cursor() as cur:
        _set_config(cur, group_id, PLAN_FEE_KEYS[plan], fee)


# ── 社團經費 ──────────────────────────────────────────────────────
ADJUST = "調整"  # 設定經費產生的調整，不算收入或支出


def _add_fund(cur, group_id: str, amount: int, category: str, note: str = "",
              user_id: str = "", ref_user: str = "", ref_count: int = 0) -> int:
    cur.execute(
        "INSERT INTO fund_entries (group_id, entry_date, amount, category, note, created_by, "
        "created_at, ref_user, ref_count) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "RETURNING id",
        (group_id, today_tw(), amount, category, note, user_id, now_ts(), ref_user, ref_count),
    )
    return cur.fetchone()[0]


def _fund_balance(cur, group_id: str) -> int:
    cur.execute("SELECT COALESCE(SUM(amount), 0) FROM fund_entries WHERE group_id=%s",
                (group_id,))
    return int(cur.fetchone()[0])


def fund_balance(group_id: str) -> int:
    with db_cursor() as cur:
        return _fund_balance(cur, group_id)


def add_fund_entry(group_id: str, amount: int, text: str, user_id: str) -> tuple[int, str, str]:
    """手動記一筆。備註的第一個詞當項目（例如「補助」「買球」）。回傳 (編號, 項目, 備註)。"""
    words = text.split(maxsplit=1)
    category = words[0] if words else ("其他收入" if amount > 0 else "其他支出")
    note = words[1] if len(words) > 1 else ""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        return _add_fund(cur, group_id, amount, category, note, user_id), category, note


def set_fund(group_id: str, target: int, user_id: str) -> int:
    """把經費餘額設成 target（記一筆調整，不算收支）。回傳調整的差額。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        diff = target - _fund_balance(cur, group_id)
        if diff:
            _add_fund(cur, group_id, diff, ADJUST, "設定經費", user_id)
        return diff


@dataclass
class DeletedEntry:
    day: date
    amount: int
    category: str
    note: str
    restored: str | None = None  # 恢復了誰的帳目（零打）
    count: int = 0
    calibrated: bool = False  # 之後有「設定經費」：餘額以那次設定為準，不變


def _absorb_into_calibration(cur, group_id: str, entry_id: int, amount: int) -> bool:
    """刪掉的紀錄之後如果有「設定經費」，把差額併進那次調整，餘額不變。"""
    cur.execute("UPDATE fund_entries SET amount=amount+%s WHERE id = ("
                "SELECT id FROM fund_entries WHERE group_id=%s AND category=%s AND id > %s "
                "ORDER BY id LIMIT 1)", (amount, group_id, ADJUST, entry_id))
    return cur.rowcount > 0


def delete_fund_entry(group_id: str, entry_id: int) -> DeletedEntry | None:
    """刪掉一筆。如果是「已繳」記的零打收入，把那個人的次數和欠款恢復。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        cur.execute("DELETE FROM fund_entries WHERE group_id=%s AND id=%s "
                    "RETURNING entry_date, amount, category, note, ref_user, ref_count",
                    (group_id, entry_id))
        row = cur.fetchone()
        if row is None:
            return None
        day, amount, category, note, ref_user, ref_count = row
        deleted = DeletedEntry(day, amount, category, note)
        # 之後又「設定經費」過的話，餘額以那次的實際金額為準：把差額併進那次調整
        deleted.calibrated = _absorb_into_calibration(cur, group_id, entry_id, amount)
        if category == "零打" and ref_user and amount > 0:
            cur.execute("UPDATE users SET count=count+%s, amount=amount+%s "
                        "WHERE user_id=%s AND group_id=%s RETURNING name",
                        (ref_count, amount, ref_user, group_id))
            restored = cur.fetchone()
            if restored:
                deleted.restored, deleted.count = restored[0] or ref_user[-4:], ref_count
        return deleted


def _revert_member_fee_today(cur, group_id: str, user_id: str) -> int:
    """會員今天才加入又被移除（多半是加錯）：把今天記的會費從經費刪掉。回傳金額。"""
    cur.execute(
        "DELETE FROM fund_entries WHERE id = (SELECT id FROM fund_entries WHERE group_id=%s "
        "AND ref_user=%s AND category='會費' AND entry_date=%s ORDER BY id DESC LIMIT 1) "
        "RETURNING amount, id",
        (group_id, user_id, today_tw()),
    )
    row = cur.fetchone()
    if not row:
        return 0
    _absorb_into_calibration(cur, group_id, row[1], row[0])
    return row[0]


def _charge_court_fee(cur, group_id: str, chat: str | None = None) -> bool:
    """活動結束：從社團經費扣掉該場地的場地費。社團有設場地、這場卻沒扣到時回傳 False。"""
    cur.execute("SELECT started_at, venue FROM events WHERE group_id=%s", (chat or group_id,))
    row = cur.fetchone()
    venue = _get_venue(cur, group_id, row[1]) if row and row[1] else None
    if venue and venue.court_fee > 0:
        day = datetime.fromtimestamp(row[0], TW).date()
        _add_fund(cur, group_id, -venue.court_fee, "場地費", f"{day:%m/%d} {venue.name}")
        return True
    if venue:
        return True  # 場地費設 0：本來就不用扣
    cur.execute("SELECT 1 FROM venues WHERE group_id=%s LIMIT 1", (group_id,))
    return cur.fetchone() is None


def _pm(n: int) -> str:
    """＋1,000／－500（全形符號，LINE 裡比較整齊）。"""
    return f"{'＋' if n >= 0 else '－'}{abs(n):,}"


def _fund_label(day: date, category: str, note: str) -> str:
    # 場地費的備註開頭是活動日期；跟記錄日期同一天就不重複顯示
    if note.startswith(f"{day:%m/%d} "):
        note = note[6:]
    return category + (f" {note}" if note else "")


def build_fund_message(group_id: str, limit: int = 10) -> str:
    with db_cursor() as cur:
        cur.execute(
            "SELECT id, entry_date, amount, category, note, running FROM ("
            "  SELECT *, SUM(amount) OVER (ORDER BY id) AS running FROM fund_entries "
            "  WHERE group_id=%s) t ORDER BY id DESC LIMIT %s",
            (group_id, limit),
        )
        rows = cur.fetchall()
        balance = _fund_balance(cur, group_id)
    lines = [f"💰 {_group_label(group_id)}｜社團經費", f"餘額 {balance:,} 元"]
    if not rows:
        lines += ["", "還沒有任何紀錄，先打「設定經費 目前金額」"]
        return "\n".join(lines)
    current_day = None
    for entry_id, day, amount, category, note, running in rows:
        if day != current_day:
            lines += ["", f"{day:%m/%d}"]
            current_day = day
        if category == ADJUST:
            text = f"設定經費為 {int(running):,}"
        else:
            text = f"{_pm(amount)}　{_fund_label(day, category, note)}"
        lines.append(f"  {text}　#{entry_id}")
    lines += ["", "刪除記錯的：打「刪除紀錄 編號」"]
    return "\n".join(lines)


def build_fund_report(group_id: str, year: int | None = None, month: int | None = None) -> str:
    """盈虧：期間內的收入、支出按項目加總（設定經費的調整不算）。"""
    today = today_tw()
    year = year or today.year
    if month:
        start = date(year, month, 1)
        end, title = month_end(start), f"{year} 年 {month} 月"
    else:
        start, end, title = date(year, 1, 1), date(year, 12, 31), f"{year} 年"
    with db_cursor() as cur:
        cur.execute(
            "SELECT category, amount > 0, SUM(amount), COUNT(*) FROM fund_entries "
            "WHERE group_id=%s AND category <> %s AND entry_date BETWEEN %s AND %s "
            "GROUP BY category, amount > 0 ORDER BY ABS(SUM(amount)) DESC",
            (group_id, ADJUST, start, end),
        )
        sums = cur.fetchall()
        cur.execute(
            "SELECT EXTRACT(MONTH FROM entry_date)::int, SUM(amount) FROM fund_entries "
            "WHERE group_id=%s AND category <> %s AND entry_date BETWEEN %s AND %s "
            "GROUP BY 1 ORDER BY 1",
            (group_id, ADJUST, start, end),
        )
        by_month = cur.fetchall()
        balance = _fund_balance(cur, group_id)
    income = [(c, int(a), n) for c, positive, a, n in sums if positive]
    expense = [(c, -int(a), n) for c, positive, a, n in sums if not positive]
    total_in, total_out = sum(a for _, a, _ in income), sum(a for _, a, _ in expense)

    def item(c: str, a: int, n: int) -> str:
        return f"  {_pm(a)}　{c}" + (f"（{n} 筆）" if n > 1 else "")

    net = total_in - total_out
    verdict = f"賺 {net:,} 元 ✅" if net >= 0 else f"賠 {-net:,} 元 ❌"
    lines = [f"📊 {_group_label(group_id)}｜{title}盈虧", verdict, "", f"收入 {total_in:,}"]
    lines += [item(c, a, n) for c, a, n in income] or ["  （無）"]
    lines += [f"支出 {total_out:,}"]
    lines += [item(c, -a, n) for c, a, n in expense] or ["  （無）"]
    if not month and len(by_month) > 1:
        lines += ["", "每月"] + [f"  {m} 月　{_pm(int(a))}" for m, a in by_month]
    lines += ["", f"目前社團經費 {balance:,} 元"]
    return "\n".join(lines)


@dataclass
class LedgerRow:
    started_at: int
    event_date: date
    venue: str
    court_fee: int
    ball_price_cents: int
    balls: int | None
    subsidy_share: int
    casual_income: int
    casual_units: int
    headcount: int
    member_count: int
    member_share: int
    finalized: bool
    chat_id: str = ""

    @property
    def ball_cost(self) -> int:
        return round((self.balls or 0) * self.ball_price_cents / 100)

    @property
    def income(self) -> int:
        return self.casual_income + self.member_share + self.subsidy_share

    @property
    def cost(self) -> int:
        return self.court_fee + self.ball_cost

    @property
    def net(self) -> int:
        return self.income - self.cost


def _ledger_rows(cur, group_id: str, start: date, end: date) -> list[LedgerRow]:
    cur.execute(
        """
        SELECT started_at, event_date, venue, court_fee, ball_price_cents, balls, subsidy_share,
               casual_income, casual_units, headcount, member_count, member_share, finalized,
               COALESCE(NULLIF(chat_id, ''), group_id)
        FROM event_ledger WHERE group_id=%s AND event_date BETWEEN %s AND %s
        ORDER BY started_at
        """,
        (group_id, start, end),
    )
    rows = [LedgerRow(*r) for r in cur.fetchall()]
    for row in rows:
        if row.finalized:
            continue
        live = _event_summary(cur, group_id, row.chat_id)
        if live and live["started_at"] == row.started_at:
            for key in ("casual_income", "casual_units", "headcount", "member_count",
                        "member_share"):
                setattr(row, key, live[key])
    return rows


def _money(n: int | float) -> str:
    return f"{round(n):,}"


def _signed(n: int | float) -> str:
    n = round(n)
    return f"+{n:,} ✅" if n >= 0 else f"{n:,} ❌"


def _plain_signed(n: int) -> str:
    return f"+{n:,}" if n >= 0 else f"{n:,}"


_WEEKDAYS = "一二三四五六日"


def _fmt_day(d: date) -> str:
    return f"{d:%m/%d}（{_WEEKDAYS[d.weekday()]}）"


def _known_groups() -> list[str]:
    with db_cursor() as cur:
        cur.execute(
            "SELECT group_id FROM users WHERE left(group_id, 8) <> 'private_' "
            "AND group_id NOT IN (SELECT group_id FROM group_links) "
            "AND group_id NOT IN (SELECT group_id FROM config "
            "                     WHERE key IN ('finance_club', 'bot_left')) "
            "GROUP BY group_id ORDER BY group_id"  # 順序固定，編號才不會在選的時候變動
        )
        return [r[0] for r in cur.fetchall()]


def groups_for(user_id: str) -> list[str]:
    """私訊裡可以管理的社團：超級管理員是全部，管理員是自己帶的社團。"""
    return _known_groups() if is_super_admin(user_id) else led_clubs(user_id)


def managed_group(user_id: str, exclude: str | None = None) -> str | None:
    """私訊裡的盈虧指令要看哪個群組：手動選過的優先，否則用最近開團的群組。

    exclude：不要選這個群組（綁定臨時群組時，社團不能是它自己）。
    管理員只能管自己帶的社團。
    """
    private_id = "private_" + user_id
    if not is_super_admin(user_id):
        clubs = [g for g in led_clubs(user_id) if g != exclude]
        with db_cursor() as cur:
            chosen = _get_config_text(cur, private_id, "managed_group")
        if chosen in clubs:
            return chosen
        return clubs[0] if clubs else None
    with db_cursor() as cur:
        chosen = _get_config_text(cur, private_id, "managed_group")
    # 選過的社團如果已經不存在（例如退出群組清掉了），就不再用它
    known = [g for g in _known_groups() if g != exclude]
    if chosen in known:
        return chosen
    with db_cursor() as cur:
        cur.execute(
            "SELECT group_id FROM event_ledger WHERE group_id = ANY(%s) "
            "ORDER BY started_at DESC LIMIT 1",
            (known,),
        )
        row = cur.fetchone()
    if row:
        return row[0]
    return known[0] if known else None


def _club_choice(user_id: str, chat_id: str, command: str,
                 number: str | None) -> tuple[str | None, str | None]:
    """「設定帳務群組」「綁定社團」要用哪個社團。回傳 (社團, 要回覆的選單)。
    只有一個可選就直接用；不只一個就列出來讓人選，不自動猜。"""
    clubs = [g for g in groups_for(user_id) if g != chat_id]
    if number and 1 <= int(number) <= len(clubs):
        return clubs[int(number) - 1], None
    if not number and len(clubs) <= 1:
        return (clubs[0] if clubs else None), None
    if not clubs:
        return None, None
    lines = ["沒有這個編號" if number else "要用哪個社團？"]
    lines += [f"  {i}. {_group_label(g)}" for i, g in enumerate(clubs, 1)]
    lines.append(f"請打「{command} 編號」，例如「{command} 1」")
    return None, "\n".join(lines)


def set_managed_group(user_id: str, group_id: str) -> None:
    with db_cursor() as cur:
        _set_config(cur, "private_" + user_id, "managed_group", group_id)


def build_finance_help(in_finance_group: bool = False) -> str:
    where = "帳務群組" if in_finance_group else "私訊"
    lines = [
        f"💰 社團經費（{where}）",
        "",
        "【查看】",
        "經費：目前餘額與最近的紀錄",
        "盈虧：今年賺賠；盈虧 2026/12：指定月份；盈虧 2025：整年",
        "",
        "【記帳】",
        "設定經費 12000：把目前的經費設成這個金額",
        "收入 35000 補助／支出 900 買球：第一個詞是項目",
        "刪除紀錄 編號：刪掉記錯的一筆（已繳標錯人時，會把他的帳目恢復）",
        "（按「已繳」收到的錢、新增會員的會費會自動記入；活動結束自動扣場地費）",
        "",
        "【設定】",
        "設定會費 年繳 7000（半年繳、季繳同樣）",
        "設定場地 晴天 場地費1040 零打200",
        "設定場地 平價 場地費160 零打120 只收零打",
        "場地列表／刪除場地 名稱",
        "狀態；打場地名稱看詳細",
        "設定報名人數上限 8／設定單價 60／設定單次上限 10",
        "設定社團公告（換行輸入內容）／刪除社團公告",
    ]
    if not in_finance_group:
        lines.append("管理群組：查看或切換要管理的社團")
    return "\n".join(lines)


def _venue_line(v: Venue) -> str:
    parts = [f"場地費 {v.court_fee}"]
    parts.append(f"零打 {v.casual_price}" if v.casual_price is not None else "零打 用群組單價")
    parts.append("會員免費" if v.members_included else "只收零打")
    return f"  {v.name}：" + "、".join(parts)


def get_balance(user_id: str, group_id: str) -> tuple[int, int]:
    """回傳 (累積次數, 應繳金額)。"""
    with db_cursor() as cur:
        cur.execute(
            "SELECT count, amount FROM users WHERE user_id=%s AND group_id=%s",
            (user_id, group_id),
        )
        row = cur.fetchone()
    return (row[0] or 0, row[1] or 0) if row else (0, 0)


def mark_paid(user_id: str, group_id: str, by: str = "") -> int:
    """清掉帳目，收到的錢記進社團經費（零打）。回傳收到的金額。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        cur.execute(
            "SELECT amount, name, count FROM users WHERE user_id=%s AND group_id=%s FOR UPDATE",
            (user_id, group_id),
        )
        row = cur.fetchone()
        cur.execute(
            "UPDATE users SET count=0, amount=0 WHERE user_id=%s AND group_id=%s",
            (user_id, group_id),
        )
        paid = row[0] if row and row[0] else 0
        if paid > 0:
            _add_fund(cur, group_id, paid, "零打", row[1] or "", by,
                      ref_user=user_id, ref_count=row[2] or 0)
        return paid


_GROUP_TABLES = ("users", "signups", "waitlist", "events", "config", "yearly_members",
                 "members", "group_admins", "announcements", "attendance", "venues",
                 "event_ledger", "finance_entries", "fund_entries")


# ══════════════════════════════════════════════════════════════════
# 臨時群組綁定到社團
# ══════════════════════════════════════════════════════════════════

def club_of(chat_id: str) -> str:
    """這個群組的資料掛在哪個社團（沒綁定就是自己）。"""
    with db_cursor() as cur:
        cur.execute("SELECT club_id FROM group_links WHERE group_id=%s", (chat_id,))
        row = cur.fetchone()
    return row[0] if row else chat_id


def _has_own_data(cur, chat_id: str) -> bool:
    """這個群組本身就是社團（有場次、場地、會員、經費或欠款）。"""
    cur.execute(
        "SELECT 1 FROM event_ledger WHERE group_id=%(g)s UNION SELECT 1 FROM venues "
        "WHERE group_id=%(g)s UNION SELECT 1 FROM members WHERE group_id=%(g)s "
        "UNION SELECT 1 FROM fund_entries WHERE group_id=%(g)s "
        "UNION SELECT 1 FROM group_links WHERE club_id=%(g)s "
        "UNION SELECT 1 FROM users WHERE group_id=%(g)s AND (amount > 0 OR count > 0) LIMIT 1",
        {"g": chat_id},
    )
    return cur.fetchone() is not None


def link_group(chat_id: str, club_id: str, user_id: str) -> str:
    """把臨時群組綁到社團。回傳 ok / self / active / is_club / has_data。"""
    if chat_id == club_id:
        return "self"
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, club_id)
        if _get_config_text(cur, chat_id, "finance_club"):
            return "finance"
        # 已經有自己資料的群組（例如主群組）不能被綁走，否則它的帳會「看不見」
        cur.execute(
            "SELECT 1 FROM event_ledger WHERE group_id=%s UNION SELECT 1 FROM venues "
            "WHERE group_id=%s UNION SELECT 1 FROM members WHERE group_id=%s "
            "UNION SELECT 1 FROM users WHERE group_id=%s AND (amount > 0 OR count > 0) LIMIT 1",
            (chat_id, chat_id, chat_id, chat_id),
        )
        if cur.fetchone():
            return "has_data"
        cur.execute("SELECT 1 FROM events WHERE group_id=%s AND expires_at > %s",
                    (chat_id, now_ts()))
        if cur.fetchone():
            return "active"
        cur.execute("SELECT 1 FROM group_links WHERE club_id=%s LIMIT 1", (chat_id,))
        if cur.fetchone():
            return "is_club"  # 這個群組本身就是別人綁定的社團
        cur.execute(
            "INSERT INTO group_links (group_id, club_id, linked_by, linked_at) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT (group_id) DO UPDATE SET "
            "club_id = EXCLUDED.club_id, linked_by = EXCLUDED.linked_by, "
            "linked_at = EXCLUDED.linked_at",
            (chat_id, club_id, user_id, now_ts()),
        )
        return "ok"


def unlink_group(chat_id: str) -> bool:
    with db_cursor() as cur:
        cur.execute("DELETE FROM group_links WHERE group_id=%s", (chat_id,))
        return cur.rowcount > 0


def should_warn_unlinked(chat_id: str) -> bool:
    """新的、沒綁定的群組第一次開團時提醒一次（已經有自己資料的群組不提醒）。"""
    if chat_id.startswith("private_"):
        return False
    with db_cursor() as cur:
        cur.execute("SELECT 1 FROM group_links WHERE group_id=%s", (chat_id,))
        if cur.fetchone():
            return False
        cur.execute(
            "SELECT 1 FROM event_ledger WHERE group_id=%s UNION SELECT 1 FROM venues "
            "WHERE group_id=%s UNION SELECT 1 FROM members WHERE group_id=%s LIMIT 1",
            (chat_id, chat_id, chat_id),
        )
        if cur.fetchone():
            return False
        cur.execute("SELECT 1 FROM event_ledger WHERE group_id <> %s LIMIT 1", (chat_id,))
        if not cur.fetchone():
            return False  # 只有這一個群組，沒有社團可以綁
        if _get_config_text(cur, chat_id, "unlinked_warned"):
            return False
        _set_config(cur, chat_id, "unlinked_warned", "1")
        return True


# ══════════════════════════════════════════════════════════════════
# 社團公告
# ══════════════════════════════════════════════════════════════════

def get_announcement(group_id: str) -> str | None:
    with db_cursor() as cur:
        cur.execute("SELECT content FROM announcements WHERE group_id=%s", (group_id,))
        row = cur.fetchone()
    return row[0] if row else None


def set_announcement(group_id: str, content: str, user_id: str) -> None:
    with db_cursor() as cur:
        cur.execute(
            """
            INSERT INTO announcements (group_id, content, updated_by, updated_at)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (group_id) DO UPDATE SET content = EXCLUDED.content,
                updated_by = EXCLUDED.updated_by, updated_at = EXCLUDED.updated_at
            """,
            (group_id, content, user_id, now_ts()),
        )


def delete_announcement(group_id: str) -> bool:
    with db_cursor() as cur:
        cur.execute("DELETE FROM announcements WHERE group_id=%s", (group_id,))
        return cur.rowcount > 0


def format_announcement(content: str) -> str:
    return f"📢 社團公告\n\n{content}"


def clear_group_data(group_id: str) -> None:
    """退出群組前清除這個群組的所有資料。"""
    with db_cursor(transaction=True) as cur:
        for table in _GROUP_TABLES:  # 表名是常數
            cur.execute(f"DELETE FROM {table} WHERE group_id=%s", (group_id,))
        # 指向這個社團的私訊選擇、帳務群組、臨時群組綁定也一起拿掉
        cur.execute("DELETE FROM config WHERE key IN ('managed_group', 'finance_club') "
                    "AND value=%s", (group_id,))
        cur.execute("DELETE FROM group_links WHERE club_id=%s", (group_id,))


# ══════════════════════════════════════════════════════════════════
# 訊息組裝
# ══════════════════════════════════════════════════════════════════

@dataclass
class Msg:
    """要送出的文字。mentions 對應文字裡的 {key}，送出時會變成真正的 @。"""
    text: str
    mentions: dict[str, str] = field(default_factory=dict)


def _safe(name: str) -> str:
    """含 @ 的訊息裡，名稱的大括號要換掉，避免被當成 @ 的位置。"""
    return name.replace("{", "｛").replace("}", "｝")


def build_list_message(group_id: str, header: Msg | None = None,
                       mention_members: bool = False, chat: str | None = None) -> Msg:
    ek = chat or _chat_for(group_id) or group_id
    with db_cursor() as cur:
        cur.execute(
            """
            SELECT s.user_id, COALESCE(NULLIF(u.name, ''), s.name), s.count, s.member_slot,
                   m.plan, s.trial_slot
            FROM signups s
            LEFT JOIN users u ON u.user_id = s.user_id AND u.group_id = %s
            LEFT JOIN members m ON m.user_id = s.user_id AND m.group_id = %s
            WHERE s.group_id = %s AND s.count > 0
            ORDER BY s.seq
            """,
            (group_id, group_id, ek),
        )
        rows = cur.fetchall()
        cur.execute(
            """
            SELECT w.user_id, COALESCE(NULLIF(u.name, ''), w.name)
            FROM waitlist w
            LEFT JOIN users u ON u.user_id = w.user_id AND u.group_id = %s
            WHERE w.group_id = %s ORDER BY w.seq
            """,
            (group_id, ek),
        )
        waiting = cur.fetchall()
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)

    mentions = dict(header.mentions) if header else {}
    lines = [header.text, ""] if header else []
    total = sum(r[2] for r in rows)
    remaining = max(limit - total, 0)
    status = f"剩 {remaining} 位" if remaining else "已額滿 🈵"
    lines.append("🏸 打球名單")
    lines.append(f"👥 已報名 {total}／{limit} 人・{status}")
    lines.append("")
    if not rows:
        lines.append("目前無人報名")
    # 前面的數字就是人數：帶朋友的人往下多列幾行，標註 (+1)、(+2)
    number = 0
    for uid, name, count, slot, plan, trial in rows:
        name = _safe(resolve_display_name(uid, group_id, name))
        if mention_members and slot:
            key = f"m{len(mentions)}"
            mentions[key] = uid
            shown = "{" + key + "}"
        else:
            shown = fmt_name(name)
        tag = f" [{plan or '會員'}]" if slot else (" (首次免費)" if trial else "")
        number += 1
        lines.append(f"{number}. {shown}{tag}")
        for extra in range(1, count):
            number += 1
            lines.append(f"{number}. {fmt_name(name)} (+{extra})")
    if waiting:
        lines.append("")
        lines.append(f"⏳ 候補（{len(waiting)}／{WAITLIST_SIZE}）")
        for idx, (uid, name) in enumerate(waiting, 1):
            lines.append(f"  {idx}. {fmt_name(_safe(resolve_display_name(uid, group_id, name)))}")
    elif total >= limit:
        lines.append("")
        lines.append(f"⏳ 候補（0／{WAITLIST_SIZE}）：額滿後 +1 可排候補")
    return Msg("\n".join(lines), mentions)


def _promoted_header(promoted: list[tuple[str, str]], base: Msg) -> Msg:
    """在名單上方加上「候補遞補成功」並 @ 遞補的人。"""
    if not promoted:
        return base
    mentions = dict(base.mentions)
    keys = []
    for uid, _ in promoted:
        key = f"p{len(mentions)}"
        mentions[key] = uid
        keys.append("{" + key + "}")
    return Msg(base.text + f"\n🎉 {'、'.join(keys)} 候補遞補成功！", mentions)


def _bill_lines(rows, group_id: str) -> list[str]:
    lines = []
    for uid, name, count, amount in rows:
        name = resolve_display_name(uid, group_id, name)
        lines.append(f"  {fmt_name(name)}: {count}次 / {amount}元")
    return lines


_BILL_SQL = """
    SELECT u.user_id, u.name, u.count, u.amount, u.group_id
    FROM users u
    WHERE u.amount > 0 {where}
    ORDER BY u.group_id, u.amount DESC, u.count DESC
"""


def build_group_bill(group_id: str) -> str:
    with db_cursor() as cur:
        cur.execute(_BILL_SQL.format(where="AND u.group_id = %s"), (group_id,))
        rows = [r[:4] for r in cur.fetchall()]
    if not rows:
        return "✅ 目前無欠款"
    return "\n".join(["📋 群組帳單：", ""] + _bill_lines(rows, group_id))


def _group_label(group_id: str) -> str:
    if group_id.startswith("private_"):
        return "私聊"
    try:
        return line_bot_api.get_group_summary(group_id).group_name
    except Exception:
        return f"未知群組…{group_id[-4:]}"  # 機器人已經不在群組裡，查不到名稱


def build_all_bills() -> str:
    with db_cursor() as cur:
        cur.execute(_BILL_SQL.format(where=""))
        rows = cur.fetchall()
    if not rows:
        return "✅ 目前無欠款"
    lines = ["📋 全部帳單（跨所有群組）：", ""]
    current = None
    for uid, name, count, amount, gid in rows:
        if gid != current:
            current = gid
            lines.append(f"【{_group_label(gid)}】")
        lines.extend(_bill_lines([(uid, name, count, amount)], gid))
    return "\n".join(lines)


def build_member_list(group_id: str) -> str:
    rows = get_members(group_id)
    limit = get_signup_limit(group_id)
    if not rows:
        return "👥 目前沒有會員"
    today = today_tw()
    lines = [f"👥 會員名單（{len(rows)}/{limit}）："]
    for uid, name, plan, start, end, auto_join in rows:
        name = resolve_display_name(uid, group_id, name)
        note = "（尚未開始）" if start > today else ""
        if not auto_join:
            note += "（不自動報名）"
        lines.append(f"  {fmt_name(name)} {plan} {fmt_period(start, end)}{note}")
    return "\n".join(lines)


_ping_lock = threading.Lock()
_last_ping_saved = 0.0


def note_ping() -> None:
    """記下 cron 最後一次 ping 的時間（最多每 5 分鐘寫一次資料庫）。"""
    global _last_ping_saved
    now = time.time()
    with _ping_lock:
        if now - _last_ping_saved < 300:
            return
        _last_ping_saved = now
    try:
        with db_cursor() as cur:
            _set_config(cur, "default", "last_ping", now_ts())
    except DatabaseUnavailable:
        pass


def _ago(seconds: float) -> str:
    seconds = max(int(seconds), 0)
    if seconds < 60:
        return "剛剛"
    if seconds < 3600:
        return f"{seconds // 60} 分鐘前"
    if seconds < 86400:
        return f"{seconds // 3600} 小時前"
    return f"{seconds // 86400} 天前"


def _push_quota_line() -> str:
    try:
        quota = line_bot_api.get_message_quota()
        used = line_bot_api.get_message_quota_consumption().total_usage
        limit = f"{quota.value:,}" if getattr(quota, "type", "") == "limited" else "無上限"
        return f"📨 LINE 推播：本月已用 {used:,}／{limit} 則"
    except Exception as e:
        log.warning("[QUOTA] %s", e)
        return "📨 LINE 推播：查詢失敗"


def _status_events(cur, group_id: str) -> list[dict]:
    """社團底下所有群組進行中活動的摘要。"""
    cur.execute(
        "SELECT group_id, started_at, venue FROM events WHERE club_id=%s AND expires_at > %s "
        "ORDER BY started_at",
        (group_id, now_ts()),
    )
    events = []
    for chat, started_at, venue in cur.fetchall():
        cur.execute(
            "SELECT COALESCE(SUM(count), 0), "
            "COUNT(*) FILTER (WHERE member_slot AND count > 0), "
            "COUNT(*) FILTER (WHERE member_slot AND count = 0) FROM signups WHERE group_id=%s",
            (chat,),
        )
        total, members_in, members_out = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM waitlist WHERE group_id=%s", (chat,))
        events.append({"chat": chat, "started_at": started_at, "venue": venue,
                       "total": int(total), "members_in": members_in,
                       "members_out": members_out, "waiting": cur.fetchone()[0]})
    return events


def _venue_names_in_use(cur, group_id: str) -> list[str]:
    """設定過的場地，加上有紀錄但沒設定的（例如「未指定場地」）。"""
    cur.execute("SELECT name FROM venues WHERE group_id=%s ORDER BY name", (group_id,))
    names = [r[0] for r in cur.fetchall()]
    cur.execute(
        "SELECT DISTINCT venue FROM event_ledger WHERE group_id=%s "
        "UNION SELECT venue FROM events WHERE club_id=%s",
        (group_id, group_id),
    )
    for (venue,) in cur.fetchall():
        if venue not in names:
            names.append(venue)
    return names


def _venue_label(name: str) -> str:
    return name or "未指定場地"


def build_status_message(group_id: str) -> str:
    """狀態：只列出場地（打場地名稱看詳細）和系統。"""
    today = today_tw()
    now = now_ts()
    with db_cursor() as cur:
        cur.execute("SELECT pg_database_size(current_database())")
        size_mb = cur.fetchone()[0] / (1024 * 1024)
        names = _venue_names_in_use(cur, group_id)
        events = _status_events(cur, group_id)
        month_rows = _ledger_rows(cur, group_id, today.replace(day=1), month_end(today))
        last_ping = _get_config_text(cur, "default", "last_ping")

    lines = [f"📊 系統狀態（{_group_label(group_id)}）", "", "🏟 場地"]
    if not names:
        lines.append("  還沒有設定場地（私訊打「設定場地」）")
    for name in names:
        line = f"  {_venue_label(name)}"
        for ev in (e for e in events if e["venue"] == name):
            where = "" if ev["chat"] == group_id else f"・{_group_label(ev['chat'])}"
            line += f" 🟢 進行中（{ev['total']} 人{where}）"
        count = sum(1 for r in month_rows if r.venue == name)
        if count:
            line += f"｜本月 {count} 場"
        lines.append(line)
    if names:
        lines.append("  👉 打場地名稱（例如「" + _venue_label(names[0]) + "」）看詳細")

    lines += ["", "🖥 系統"]
    warn = "（⚠️ 接近免費方案上限）" if size_mb > 450 else ""
    lines.append(f"  💾 資料庫 {size_mb:.1f}／500 MB{warn}")
    if last_ping:
        ping_at = int(last_ping)
        ping_text = (f"  ⏱ cron 最後 ping：{datetime.fromtimestamp(ping_at, TW):%m/%d %H:%M}"
                     f"（{_ago(now - ping_at)}）")
        if now - ping_at > 1800:
            ping_text += "\n  ⚠️ 超過 30 分鐘沒有 ping，請檢查 cron-job.org，否則到期提醒不會發"
        lines.append(ping_text)
    else:
        lines.append("  ⏱ cron：還沒收到過 ping，請確認 cron-job.org 有啟用")
    lines.append("  " + _push_quota_line())
    started = datetime.fromtimestamp(STARTED_AT, TW)
    lines.append(f"  🔖 版本 {APP_VERSION or '未知'}｜啟動於 {started:%m/%d %H:%M}")
    return "\n".join(lines)


def find_venue_name(group_id: str, text: str) -> str | None:
    """text 是不是這個群組的場地名稱（「未指定場地」代表沒指定場地的場次）。"""
    with db_cursor() as cur:
        names = _venue_names_in_use(cur, group_id)
    if text == "未指定場地" and "" in names:
        return ""
    return text if text in names and text else None


def build_venue_detail(group_id: str, name: str) -> str:
    """打場地名稱：這個場地相關的所有資訊。"""
    today = today_tw()
    with db_cursor() as cur:
        venue = _get_venue(cur, group_id, name) if name else None
        price = _get_config_int(cur, group_id, "price", DEFAULT_PRICE)
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        max_n = _max_per_action(cur, group_id)
        fees = {plan: _get_config_int(cur, group_id, key, 0) for plan, key in PLAN_FEE_KEYS.items()}
        events = _status_events(cur, group_id)
        month_rows = [r for r in _ledger_rows(cur, group_id, today.replace(day=1), month_end(today))
                      if r.venue == name]
        year_rows = [r for r in _ledger_rows(cur, group_id, date(today.year, 1, 1), today)
                     if r.venue == name]
        cur.execute(
            "SELECT started_at, event_date FROM event_ledger WHERE group_id=%s AND venue=%s "
            "ORDER BY started_at DESC LIMIT 1",
            (group_id, name),
        )
        latest = cur.fetchone()
        last_session = None
        if latest:
            # 用 _ledger_rows 取，進行中的場次才會是即時人數
            row = next(r for r in _ledger_rows(cur, group_id, latest[1], latest[1])
                       if r.started_at == latest[0])
            last_session = (row.event_date, row.headcount)
        cur.execute(
            """
            SELECT m.user_id, COALESCE(NULLIF(u.name, ''), m.name), m.plan, m.end_date, m.auto_join
            FROM members m
            LEFT JOIN users u ON u.user_id = m.user_id AND u.group_id = m.group_id
            WHERE m.group_id = %s AND m.end_date >= %s ORDER BY m.end_date
            """,
            (group_id, today),
        )
        members = cur.fetchall()
        cur.execute(
            "SELECT COALESCE(SUM(amount), 0), COUNT(*) FROM users WHERE group_id=%s AND amount > 0",
            (group_id,),
        )
        debt_total, debtors = cur.fetchone()
        leader = _get_config_text(cur, group_id, "club_leader")
        cur.execute("SELECT content FROM announcements WHERE group_id=%s", (group_id,))
        announcement = cur.fetchone()

    members_free = venue.members_included if venue else True
    lines = [f"🏟 {_venue_label(name)}", "", "⚙️ 設定"]
    if venue:
        lines.append(_venue_line(venue).replace(f"  {venue.name}：", "  "))
    else:
        lines.append(f"  零打 {price}（群組單價）、會員免費")
    lines.append(f"  人數上限 {limit}｜單次最多 +{max_n}")
    if members_free:
        fee_text = "、".join(f"{plan} {fee:,}" for plan, fee in fees.items() if fee) or "未設定"
        lines.append(f"  會費 {fee_text}")

    lines += ["", "🏸 活動"]
    here = [e for e in events if e["venue"] == name]
    for event in here:
        opened = datetime.fromtimestamp(event["started_at"], TW).date()
        spare = max(limit - event["total"], 0)
        where = "" if event["chat"] == group_id else f"（{_group_label(event['chat'])}）"
        text = (f"  🟢 進行中{where}：{_fmt_day(opened)}開團｜報名 {event['total']}／{limit}，"
                f"剩 {spare} 位")
        if event["waiting"]:
            text += f"｜候補 {event['waiting']}"
        lines.append(text)
        if event["members_in"] or event["members_out"]:
            out = f"，{event['members_out']} 位讓出" if event["members_out"] else ""
            lines.append(f"  會員在名單上 {event['members_in']} 位{out}")
    if not here:
        others = "、".join(f"「{_venue_label(e['venue'])}」" for e in events)
        lines.append(f"  目前進行中的是{others}" if others else "  目前沒有進行中的活動")

    lines += ["", "📅 場次"]
    for label, rows in (("本月", month_rows), ("今年", year_rows)):
        if rows:
            lines.append(f"  {label} {len(rows)} 場｜平均 "
                         f"{sum(r.headcount for r in rows) / len(rows):.1f} 人")
        else:
            lines.append(f"  {label}還沒有場次")
    if last_session:
        day, headcount = last_session
        lines.append(f"  最近一場 {_fmt_day(day)}：{headcount} 人")
    lines.append(f"  群組欠款 {_money(debt_total)} 元（{debtors} 人）")

    if members_free:
        counts = {p: sum(1 for m in members if m[2] == p) for p in ("年繳", "半年繳", "季繳")}
        opted_out = sum(1 for m in members if not m[4])
        lines += ["", f"👥 會員 {len(members)} 位"]
        if members:
            detail = "｜".join(f"{p} {n}" for p, n in counts.items() if n)
            if opted_out:
                detail += f"｜不自動報名 {opted_out} 位"
            lines.append(f"  {detail}")
            soon = [m for m in members if m[3] <= today + timedelta(days=30)]
            lines.append("  30 天內到期：" + "、".join(
                f"{fmt_name(m[1] or m[0][-4:])}（{m[2]} {m[3]:%m/%d}）" for m in soon)
                if soon else "  30 天內沒有人到期")
    else:
        lines += ["", "👥 這個場地只收零打，會員不會自動列入"]

    lines += ["", "📋 群組"]
    has_admin = leader and leader != ADMIN_ID
    lines.append(f"  管理員：{fmt_name(get_user_name(leader, group_id)) if has_admin else '只有你'}")
    if announcement:
        preview = announcement[0].replace("\n", " ")
        lines.append(f"  社團公告：已設定（{preview[:15]}{'…' if len(preview) > 15 else ''}）")
    else:
        lines.append("  社團公告：未設定")
    return "\n".join(lines)


def build_help_message(is_admin: bool, is_super: bool,
                       group_id: str = "default") -> str:
    max_n = get_max_per_action(group_id)
    lines = [
        "📋 記帳機器人指令：",
        "",
        "【指令】",
        "打球+1 [場地]：開團（會員自動列入名單）",
        f"+ / +N：報名（單次最多 {max_n} 次；額滿時 +1 排候補）",
        "- / -N：取消（會員 -1 讓出名額；候補 -1 退出候補）",
        "🎁 新朋友第一次零打免費（自己 +1 或候補遞補）",
        "查帳：查看自己的帳目",
        "群組帳單：查看當前群組所有欠款",
        "名單：查看本次報名名單",
        "會員名單：查看會員與到期日",
        "自動報名 關／開：會員開團時要不要自動列入名單",
        "管理員名單：查看本群組管理員",
        "社團公告：查看社團公告",
        "出席統計 [年份]：本月（或整年）出席排行",
        "我的出席：自己今年和本月的出席場數",
    ]
    if is_admin:
        lines += [
            "",
            "【管理員指令】",
            "設定單價 [數字]（下次開團開始適用）",
            "設定報名人數上限 [數字]（不能低於會員人數）",
            "@人 +N / -N：替他人記錄",
            "已繳 @人：清除帳目（可一次 @多人，自己用「我」）",
            "季繳加入 / 半年繳加入 / 年繳加入 @人 [年份]：登記會員",
            "會員移除 @人：提早移出會員",
            "自動報名 關／開 @人：幫會員設定是否自動列入名單",
            "會員全部移除：移除所有會員（需確認）",
            "活動結束：提早結束活動",
            "活動取消：取消本場並退回所有人的費用（需確認）",
            "設定社團公告（換行輸入內容）：設定公告，新成員加入時會自動顯示",
            "刪除社團公告：清除公告",
            "狀態：場地列表與系統狀況；打場地名稱看該場地詳細",
            "設定管理員 @人：交接管理員（每個社團一位，原本的會卸任）",
            "全部清零：社團所有人的帳目歸零（不算收入，需確認）",
            "綁定社團：讓臨時群組共用社團（在臨時群組裡打）",
            "解除綁定：臨時群組不再共用社團資料",
            "設定帳務群組：在你們的帳務群組裡打（管理多個社團時會請你選）",
            "記帳：私訊機器人或在帳務群組打「幫助」",
        ]
    if is_super:
        lines += [
            "",
            "【超級管理員指令】",
            "全部帳單：查看所有群組的欠款",
            "退出群組：清除資料並退出（需確認）",
            "取消管理員：讓社團沒有管理員",
        ]
    return "\n".join(lines)


# ══════════════════════════════════════════════════════════════════
# LINE 傳送
# ══════════════════════════════════════════════════════════════════

_bot_user_id: str | None = None


def get_bot_user_id() -> str | None:
    global _bot_user_id
    if _bot_user_id is None:
        try:
            _bot_user_id = line_bot_api.get_bot_info().user_id
        except Exception as e:
            log.warning("[BOT_ID] %s", e)
    return _bot_user_id


def _to_line_message(msg: Msg | str):
    if isinstance(msg, str):
        msg = Msg(msg)
    if not msg.mentions:
        return TextMessage(text=msg.text)
    return TextMessageV2(
        text=msg.text,
        substitution={
            key: MentionSubstitutionObject(mentionee=UserMentionTarget(user_id=uid))
            for key, uid in msg.mentions.items()
        },
    )


def reply(reply_token: str, msg: Msg | str | list) -> None:
    """回覆訊息（免費）。傳 list 可以一次回覆多則（LINE 上限 5 則）。"""
    msgs = msg if isinstance(msg, list) else [msg]
    prefix = getattr(_request, "reply_prefix", None)
    if prefix:
        if isinstance(msgs[0], str):  # 只標在第一則
            msgs = [prefix + msgs[0]] + list(msgs[1:])
    line_bot_api.reply_message(
        ReplyMessageRequest(reply_token=reply_token,
                            messages=[_to_line_message(m) for m in msgs])
    )


def push(to: str, msg: Msg | str) -> None:
    line_bot_api.push_message(PushMessageRequest(to=to, messages=[_to_line_message(msg)]))


# ══════════════════════════════════════════════════════════════════
# 每日工作：會員到期提醒、移除與資料清理
# ══════════════════════════════════════════════════════════════════

_daily_lock = threading.Lock()
_last_daily_run = 0.0


def _member_notice(group_id: str, today: date) -> tuple[Msg | None, list, list, list]:
    """整理一個群組要提醒的會員。回傳 (訊息, 快到期, 今天到期, 已到期)。"""
    with db_cursor() as cur:
        cur.execute(
            """
            SELECT user_id, name, plan, end_date, reminded_before, reminded_last_day
            FROM members WHERE group_id = %s
            """,
            (group_id,),
        )
        rows = cur.fetchall()
    soon, last_day, expired = [], [], []
    for uid, name, plan, end, r_before, r_last in rows:
        if end < today:
            expired.append((uid, name, plan, end, r_last == end))
        elif end == today and r_last != end:
            last_day.append((uid, name, plan, end))
        elif today < end <= today + timedelta(days=REMIND_DAYS_BEFORE) and r_before != end:
            soon.append((uid, name, plan, end))
    unnotified_expired = [e for e in expired if not e[4]]
    if not (soon or last_day or unnotified_expired):
        return None, soon, last_day, expired
    mentions: dict[str, str] = {}

    def tag(uid: str) -> str:
        key = f"r{len(mentions)}"
        mentions[key] = uid
        return "{" + key + "}"

    lines = ["📅 會員到期提醒"]
    for uid, _, plan, end in soon:
        lines.append(f"{tag(uid)} {plan} {end:%m/%d} 到期（剩 {(end - today).days} 天）")
    for uid, _, plan, end in last_day:
        lines.append(f"{tag(uid)} {plan} 今天到期，明天起恢復零打計費")
    for uid, _, plan, end, _ in unnotified_expired:
        lines.append(f"{tag(uid)} {plan} 已於 {end:%m/%d} 到期，已移出會員")
    lines.append("續約請找管理員登記 🙏")
    return Msg("\n".join(lines), mentions), soon, last_day, expired


def run_member_reminders(today: date | None = None) -> None:
    today = today or today_tw()
    with db_cursor() as cur:
        cur.execute("SELECT DISTINCT group_id FROM members WHERE left(group_id, 8) <> 'private_'")
        groups = [r[0] for r in cur.fetchall()]
    for group_id in groups:
        msg, soon, last_day, expired = _member_notice(group_id, today)
        if msg:
            try:
                push(group_id, msg)
            except Exception as e:
                log.error("[REMIND] push failed for %s: %s", group_id[-4:], e)
                continue
        with db_cursor(transaction=True) as cur:
            _lock_group(cur, group_id)
            for uid, *_rest in soon:
                cur.execute(
                    "UPDATE members SET reminded_before = end_date "
                    "WHERE group_id=%s AND user_id=%s", (group_id, uid))
            for uid, *_rest in last_day:
                cur.execute(
                    "UPDATE members SET reminded_last_day = end_date "
                    "WHERE group_id=%s AND user_id=%s", (group_id, uid))
            for uid, *_rest in expired:
                cur.execute(
                    "DELETE FROM members WHERE group_id=%s AND user_id=%s AND end_date < %s",
                    (group_id, uid, today))


def cleanup_stale_data() -> None:
    now = now_ts()
    with db_cursor(transaction=True) as cur:
        cur.execute(
            "SELECT group_id, COALESCE(club_id, group_id) FROM events WHERE expires_at <= %s",
            (now,),
        )
        for chat, club in cur.fetchall():
            _lock_group(cur, club)
            _finish_event(cur, club, chat)
        cur.execute("DELETE FROM processed_events WHERE created_at < %s", (now - 3 * 86400,))


def run_daily_tasks(force: bool = False) -> None:
    """由 cron ping 觸發，最多每 10 分鐘跑一次；到期提醒只在早上 10 點後發。"""
    global _last_daily_run
    if not _daily_lock.acquire(blocking=False):
        return
    try:
        if not force and time.time() - _last_daily_run < DAILY_TASK_INTERVAL:
            return
        _last_daily_run = time.time()
        ensure_schema()
        cleanup_stale_data()
        if force or now_tw().hour >= REMINDER_HOUR:
            run_member_reminders()
    except DatabaseUnavailable as e:
        log.error("[DAILY] DB unavailable: %s", e)
    except Exception:
        log.exception("[DAILY] failed")
    finally:
        _daily_lock.release()


# ══════════════════════════════════════════════════════════════════
# LINE 事件處理
# ══════════════════════════════════════════════════════════════════

def parse_delta(text: str, sign: str) -> int:
    """'+' → 1、'+5' → 5；格式錯誤回傳 0。"""
    if text == sign:
        return 1
    try:
        return int(text[len(sign):])
    except ValueError:
        return 0


def _utf16_index(text: str, units: int) -> int:
    """UTF-16 的位置換算成 Python 字串的位置（表情符號在 UTF-16 算 2 個字）。"""
    return len(text.encode("utf-16-le")[:units * 2].decode("utf-16-le", "ignore"))


def _mention_span(raw: str, m) -> tuple[int, int] | None:
    """@某人 在訊息裡的起訖位置。LINE 用 UTF-16 計算字數，名字有表情符號時要換算。"""
    index, length = getattr(m, "index", None), getattr(m, "length", None)
    if index is None or not length:
        return None
    utf16 = (_utf16_index(raw, index), _utf16_index(raw, index + length))
    for start, end in (utf16, (index, index + length)):
        if raw[start:start + 1] == "@" and (end >= len(raw) or raw[end] in " \n\t\u3000+-@"):
            return start, end
    return utf16


def _mention_spans(event, raw: str) -> list[tuple[int, int]]:
    """所有 @ 的位置，由後往前排（依序刪掉不會影響前面的位置）。"""
    mention = getattr(event.message, "mention", None)
    spans = [_mention_span(raw, m) for m in (getattr(mention, "mentionees", None) or [])]
    return sorted((s for s in spans if s), reverse=True)


def _mentionees(event) -> list:
    mention = getattr(event.message, "mention", None)
    if not mention or not getattr(mention, "mentionees", None):
        return []
    bot_id = get_bot_user_id()
    return [
        m for m in mention.mentionees
        if getattr(m, "user_id", None) and m.user_id != bot_id
    ]


def strip_mentions(event, text: str) -> str:
    """移除訊息裡的 @提及，只留下指令文字。text 必須是原始訊息（index 才對得上）。"""
    for start, end in _mention_spans(event, text):
        text = text[:start] + text[end:]
    text = re.sub(r"@[^\s@]+", "", text)
    return re.sub(r"\s+", " ", text).strip()


def collect_targets(event, command: str, text: str, user_id: str, user_name: str,
                    group_id: str) -> list[tuple[str, str]]:
    """取得指令的對象：被 @ 的人、「我」（自己），或直接打的名字。"""
    targets: list[tuple[str, str]] = []
    seen = set()
    for m in _mentionees(event):
        if m.user_id in seen:
            continue
        seen.add(m.user_id)
        targets.append((m.user_id, refresh_user_name(m.user_id, group_id)))
    rest = text[len(command):].split()
    if "我" in rest and user_id not in seen:
        targets.append((user_id, user_name))
        seen.add(user_id)
        rest = [w for w in rest if w != "我"]
    if not targets and rest:
        name = " ".join(rest).lstrip("@")
        uid = get_user_by_name(name, group_id)
        if uid:
            targets.append((uid, name))
    return targets


def _signup_reply(group_id: str, result: SignupResult, actor: str, n: int) -> Msg:
    """+N 之後的回覆：狀態說明＋完整名單。"""
    if result.status == "no_event":
        return Msg("活動尚未開始，打「打球+1」開團")
    if result.status == "full":
        return Msg(f"⚠️ 人數已滿（{result.total}/{result.limit}），無法報名")
    if result.status == "waitlist_full":
        return Msg(f"⚠️ 人數已滿（{result.total}/{result.limit}），候補也已滿")
    if result.status == "already_waitlisted":
        return Msg(f"⏳ {fmt_name(actor)} 已在候補第 {result.position} 位")
    if result.status == "waitlisted":
        header = Msg(f"⏳ {fmt_name(_safe(actor))} 已加入候補（第 {result.position} 位）")
    else:
        header = Msg(f"✅ {fmt_name(_safe(actor))} +{n}")
        if result.trial:
            header = Msg(header.text + f"\n🎁 {fmt_name(_safe(actor))} 第一次零打免費！")
    return build_list_message(group_id, header)


def _minus_reply(group_id: str, result: SignupResult, actor: str, n: int,
                 self_action: bool) -> Msg:
    if result.status == "no_event":
        return Msg("⚠️ 活動尚未開始或已結束")
    if result.status == "not_signed_up":
        return Msg("請先「+1」報名" if self_action else f"{fmt_name(actor)} 不在名單上")
    if result.status == "insufficient":
        who = "目前" if self_action else f"{fmt_name(actor)} 目前"
        return Msg(f"⚠️ 次數不足，{who}最多可扣 {result.user_count} 次")
    if result.status == "left_waitlist":
        header = Msg(f"➖ {fmt_name(_safe(actor))} 退出候補")
    else:
        header = Msg(f"➖ {fmt_name(_safe(actor))} -{n}")
    header = _promoted_header(result.promoted, header)
    return build_list_message(group_id, header)


def handle_admin_mention_delta(event, group_id: str, reply_token: str) -> bool:
    """管理員「@人 +N / @人 -N」。有處理就回傳 True。"""
    targets = _mentionees(event)
    if not targets:
        return False
    target = targets[0]
    raw = event.message.text
    rest = raw
    for start, end in _mention_spans(event, raw):
        rest = rest[:start] + rest[end:]
    rest = rest.strip()
    if not rest.startswith(("+", "-")):
        return False
    sign = rest[0]
    n = parse_delta(rest, sign)
    if n <= 0:
        return False

    if len({m.user_id for m in targets}) > 1:
        reply(reply_token, "⚠️ 一次只能幫一個人 +／-，請分開打")
        return True

    fallback = ""
    span = _mention_span(raw, target)
    if span:
        fallback = raw[span[0]:span[1]].lstrip("@").strip()
    target_name = refresh_user_name(target.user_id, group_id, fallback)

    if sign == "+":
        result = add_signup(group_id, target.user_id, target_name, n, by_admin=True)
        reply(reply_token, _signup_reply(group_id, result, target_name, n))
    else:
        result = remove_signup(group_id, target.user_id, n)
        reply(reply_token, _minus_reply(group_id, result, target_name, n, self_action=False))
    return True


def _parse_int_arg(text: str) -> int | None:
    try:
        value = int(text.split()[-1])
    except (ValueError, IndexError):
        return None
    return value if abs(value) <= MAX_FUND_AMOUNT else None  # 太大的數字會讓資料庫出錯


# ── 二次確認 ───────────────────────────────────────────────────────

_pending: dict[tuple[str, str], tuple[str, int, str | None]] = {}
_pending_lock = threading.Lock()

CONFIRM_PROMPTS = {
    "活動取消": "這會取消本場活動，退回所有人這一場的次數與費用",
    "退出群組": "這會清除本群組所有資料，並讓機器人退出群組",
    "會員全部移除": "這會移除本群組所有會員",
}


def clear_all_balances(group_id: str) -> int:
    """社團所有人的次數與欠款歸零（不記入經費）。回傳清掉幾個人。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        cur.execute(
            "UPDATE users SET count=0, amount=0 WHERE group_id=%s AND (count<>0 OR amount<>0) "
            "RETURNING amount",
            (group_id,),
        )
        return len(cur.fetchall())


def _clear_all_balances_summary(group_id: str) -> tuple[int, int]:
    with db_cursor() as cur:
        cur.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM users "
                    "WHERE group_id=%s AND (count<>0 OR amount<>0)", (group_id,))
        n, total = cur.fetchone()
    return int(n), int(total)


def request_confirmation(group_id: str, user_id: str, command: str,
                         payload: str | None = None, prompt: str | None = None) -> str:
    with _pending_lock:
        _pending[(group_id, user_id)] = (command, now_ts() + CONFIRM_SECONDS, payload)
    if prompt is None:
        prompt = f"⚠️ 確定要「{command}」嗎？{CONFIRM_PROMPTS[command]}。"
    return f"{prompt}\n請在 {CONFIRM_SECONDS} 秒內回覆「確認」。"


def take_confirmation(group_id: str, user_id: str) -> tuple[str, str | None] | None:
    with _pending_lock:
        item = _pending.pop((group_id, user_id), None)
    if item and item[1] >= now_ts():
        return item[0], item[2]
    return None


# ── 重複事件 ───────────────────────────────────────────────────────

def is_duplicate_event(event) -> bool:
    """LINE 逾時重送同一個事件時，只處理一次（+1 不會被算兩次）。"""
    event_id = getattr(event, "webhook_event_id", None)
    if not event_id:
        return False
    with db_cursor() as cur:
        cur.execute(
            "INSERT INTO processed_events (event_id, created_at) VALUES (%s, %s) "
            "ON CONFLICT DO NOTHING",
            (event_id, now_ts()),
        )
        return cur.rowcount == 0


@handler.add(MessageEvent, message=TextMessageContent)
def handle_message(event) -> None:
    reply_token = event.reply_token
    try:
        ensure_schema()
        if is_duplicate_event(event):
            log.info("Skip duplicate event %s", event.webhook_event_id)
            return
        chat = get_group_id(event)
        _request.chat, _request.club = chat, club_of(chat)
        _mark_bot_present(chat)
        _handle_message(event)
    except DatabaseUnavailable as e:
        log.error("DB unavailable while handling message: %s", e)
        _safe_reply(reply_token, "❌ 資料庫暫時無法連線，請稍後再試")
    except Exception:
        log.exception("Error while handling message")
        _safe_reply(reply_token, "❌ 發生錯誤，請稍後再試")
    finally:
        _request.chat = _request.club = None


def _mark_bot_present(chat_id: str) -> None:
    """收得到這個群組的訊息，就代表機器人還在（或又回來了）。"""
    with db_cursor() as cur:
        cur.execute("DELETE FROM config WHERE group_id=%s AND key='bot_left'", (chat_id,))


def _safe_reply(reply_token: str, text: str) -> None:
    try:
        reply(reply_token, text)
    except Exception:
        log.exception("Reply failed")


def _execute_confirmed(command: str, group_id: str, reply_token: str, source_type: str,
                       chat_id: str | None = None) -> None:
    chat_id = chat_id or group_id
    if command == "活動取消":
        result = cancel_event(group_id)
        if result is None:
            reply(reply_token, "目前沒有進行中的活動")
            return
        people = result.participants + result.waitlisted
        mentions = {f"c{i}": uid for i, (uid, _) in enumerate(people)}
        text = "❌ 本場活動取消，大家這一場的費用都已退回"
        if mentions:
            text += "\n" + " ".join("{" + key + "}" for key in mentions)
        reply(reply_token, Msg(text, mentions))
    elif command == "全部清零":
        if club_has_active_event(group_id):
            reply(reply_token, "⚠️ 還有進行中的活動（包含臨時群組），請先打「活動結束」再清零")
            return
        count = clear_all_balances(group_id)
        reply(reply_token, f"✅ 已把 {count} 人的帳目清為 0（不算收入，社團經費不變）"
              if count else "目前沒有人有帳目")
    elif command == "會員全部移除":
        count = remove_all_members(group_id)
        reply(reply_token, f"✅ 已移除全部 {count} 位會員" if count else "👥 目前沒有會員")
    elif command == "退出群組":
        if chat_id != group_id:
            # 臨時群組：只解除綁定、離開，社團的資料全部保留
            reply(reply_token, "👋 即將離開這個群組，社團的帳目與紀錄都會保留")
            unlink_group(chat_id)
            with db_cursor() as cur:
                _clear_event(cur, chat_id)
        else:
            reply(reply_token, "👋 已清除所有資料，即將退出群組...")
            clear_group_data(group_id)
            with db_cursor() as cur:
                cur.execute("DELETE FROM group_links WHERE club_id=%s", (group_id,))
        if source_type == "group":
            line_bot_api.leave_group(chat_id)
        else:
            line_bot_api.leave_room(chat_id)


# 金額後面緊接著小數點、逗號或「萬」這類單位時不接受，避免「1.5萬」被記成 1 元
_ENTRY_RE = re.compile(r"^(支出|收入)\s*(\d+)(?![\d.,．，萬千百])(?:元|塊)?\s*(.*)$")
_THOUSANDS_RE = re.compile(r"(?<=\d)[,，](?=\d{3}(?!\d))")
_REPORT_RE = re.compile(r"^(?:今年)?盈虧(?:統計)?(?:\s*(20\d\d)(?:\s*[/年-]\s*(\d{1,2})\s*月?)?)?$")
_REMOVED_FINANCE = ("用球", "設定球價", "本場盈虧", "場地費 ")


def set_max_per_action(group_id: str, n: int) -> None:
    with db_cursor() as cur:
        _set_config(cur, group_id, "max_per_action", n)


def _handle_private_settings(text: str, raw: str, group_id: str, user_id: str,
                             reply_token: str) -> bool:
    """在私訊裡改群組設定（狀態、人數上限、單價、單次上限、社團公告）。"""
    if text == "狀態":
        reply(reply_token, build_status_message(group_id))
        return True
    if text.startswith("設定報名人數上限"):
        value = _parse_int_arg(text)
        if value is None or value <= 0:
            reply(reply_token, "❌ 格式：設定報名人數上限 8")
            return True
        result = set_signup_limit(group_id, value)
        if result.status == "below_members":
            reply(reply_token, f"⚠️ 目前有 {result.members} 位會員，上限不能低於 {result.members} 人")
            return True
        promoted = "、".join(fmt_name(n) for _, n in result.promoted)
        reply(reply_token, f"✅ 報名人數上限 {value} 人" + (f"（{promoted} 從候補遞補）" if promoted else ""))
        return True
    if text.startswith("設定單價"):
        value = _parse_int_arg(text)
        if value is None or value < 0:
            reply(reply_token, "❌ 格式：設定單價 60")
            return True
        set_price(group_id, value)
        reply(reply_token, f"✅ 群組單價 {value} 元（開團沒指定場地時使用，下次開團開始適用）")
        return True
    if text.startswith("設定單次上限"):
        value = _parse_int_arg(text)
        if value is None or value <= 0:
            reply(reply_token, "❌ 格式：設定單次上限 10")
            return True
        set_max_per_action(group_id, value)
        reply(reply_token, f"✅ 單次最多 +{value}")
        return True
    if text.startswith("設定社團公告"):
        content = raw[raw.index("設定社團公告") + len("設定社團公告"):].strip()
        if not content:
            reply(reply_token, "❌ 請在「設定社團公告」後面換行，輸入公告內容")
        elif len(content) > ANNOUNCEMENT_MAX_LENGTH:
            reply(reply_token, f"❌ 公告太長了（{len(content)} 字），最多 {ANNOUNCEMENT_MAX_LENGTH} 字")
        else:
            set_announcement(group_id, content, user_id)
            reply(reply_token, [f"✅ 「{_group_label(group_id)}」的社團公告已更新", format_announcement(content)])
        return True
    if text == "刪除社團公告":
        reply(reply_token, "✅ 已刪除社團公告" if delete_announcement(group_id) else "目前沒有社團公告")
        return True
    return False


def _handle_finance_command(text: str, user_id: str, reply_token: str, raw: str = "",
                            group_id: str | None = None, can_write: bool = True) -> bool:
    """社團經費與設定指令。group_id 為 None 是私訊（看目前管理的社團），
    否則是帳務群組。有處理就回傳 True。"""
    try:
        return _finance_command(text, user_id, reply_token, raw, group_id, can_write)
    finally:
        _request.reply_prefix = None


def _finance_command(text: str, user_id: str, reply_token: str, raw: str,
                     group_id: str | None, can_write: bool) -> bool:
    private = group_id is None
    text = _THOUSANDS_RE.sub("", text)  # 「1,000」當成 1000
    if private and text.startswith("管理群組"):
        groups = groups_for(user_id)
        arg = text[len("管理群組"):].strip()
        if arg.isdigit() and 1 <= int(arg) <= len(groups):
            set_managed_group(user_id, groups[int(arg) - 1])
            reply(reply_token, f"✅ 之後私訊的指令都是管理「{_group_label(groups[int(arg) - 1])}」")
            return True
        current = managed_group(user_id)
        lines = ["要管理哪個社團？打「管理群組 編號」切換："]
        for i, gid in enumerate(groups, 1):
            mark = "（目前）" if gid == current else ""
            lines.append(f"  {i}. {_group_label(gid)}{mark}")
        reply(reply_token, "\n".join(lines) if groups else "目前沒有任何群組的資料")
        return True
    if private:
        group_id = managed_group(user_id)
    if text in ("幫助", "help", "盈虧指令", "經費指令"):
        reply(reply_token, build_finance_help(not private))
        return True
    if text.startswith(_REMOVED_FINANCE) or text == "場地費":
        reply(reply_token, "這個指令已經拿掉了。現在記帳用「收入／支出」，看帳用「經費」「盈虧」")
        return True
    if group_id:
        venue_name = find_venue_name(group_id, text)
        if venue_name is not None:
            reply(reply_token, build_venue_detail(group_id, venue_name))
            return True

    view_commands = ("經費", "盈虧", "今年盈虧", "狀態", "場地列表")
    write_prefixes = ("支出", "收入", "設定經費", "刪除紀錄", "設定會費", "設定場地", "刪除場地",
                      "設定報名人數上限", "設定單價", "設定單次上限", "設定社團公告",
                      "刪除社團公告")
    is_report = _REPORT_RE.match(text) is not None
    if text not in view_commands and not is_report and not text.startswith(write_prefixes):
        return False
    if group_id is None:
        reply(reply_token, "還沒有任何群組的資料，先在群組裡開一次團吧")
        return True
    if text.startswith(write_prefixes) and not can_write:
        reply(reply_token, "⚠️ 只有管理員可以記帳或改設定")
        return True
    if private and text.startswith(write_prefixes):
        # 私訊可能管好幾個社團：記帳和設定的回覆都標出是哪個社團，避免記錯
        _request.reply_prefix = f"［{_group_label(group_id)}］"

    if text == "經費":
        reply(reply_token, build_fund_message(group_id))
        return True
    if is_report:
        match = _REPORT_RE.match(text)
        year = int(match.group(1)) if match.group(1) else None
        month = int(match.group(2)) if match.group(2) else None
        if month is not None and not 1 <= month <= 12:
            reply(reply_token, "❌ 月份要在 1～12 之間")
            return True
        reply(reply_token, build_fund_report(group_id, year, month))
        return True
    if _handle_private_settings(text, raw or text, group_id, user_id, reply_token):
        return True

    if text.startswith("設定經費"):
        value = _parse_int_arg(text.replace("-", " -"))
        if value is None:
            reply(reply_token, "❌ 格式：設定經費 12000（目前社團手上的錢）")
            return True
        diff = set_fund(group_id, value, user_id)
        reply(reply_token, f"✅ 社團經費設為 {value:,} 元"
                           + (f"（調整 {_plain_signed(diff)}，不算收支）" if diff else ""))
        return True

    match = _ENTRY_RE.match(text)
    if match:
        amount = int(match.group(2))
        if amount <= 0:
            reply(reply_token, "❌ 金額要大於 0")
            return True
        if amount > MAX_FUND_AMOUNT:
            reply(reply_token, "❌ 金額太大了，請確認一下")
            return True
        sign = -1 if match.group(1) == "支出" else 1
        entry_id, category, note = add_fund_entry(group_id, sign * amount, match.group(3).strip(),
                                                  user_id)
        reply(reply_token, f"✅ #{entry_id} {match.group(1)} {amount:,} 元（{category}"
                           f"{' ' + note if note else ''}）\n"
                           f"💰 社團經費：{fund_balance(group_id):,} 元")
        return True
    if text.startswith(("支出", "收入")):
        reply(reply_token, "❌ 格式：收入 35000 補助／支出 900 買球（金額請寫整數，例如 15000）")
        return True

    if text.startswith("刪除紀錄"):
        arg = text[len("刪除紀錄"):].strip().lstrip("#")
        deleted = delete_fund_entry(group_id, int(arg)) if arg.isdigit() else None
        if deleted is None:
            reply(reply_token, "找不到這筆紀錄，先打「經費」看編號")
            return True
        message = (f"✅ 已刪除 {deleted.day:%m/%d} {_plain_signed(deleted.amount)} {deleted.category}"
                   f"{' ' + deleted.note if deleted.note else ''}")
        if deleted.restored:
            message += (f"\n↩️ 已恢復 {fmt_name(deleted.restored)} 的帳目"
                        f"（{deleted.count} 次、{deleted.amount:,} 元）")
        message += f"\n💰 社團經費：{fund_balance(group_id):,} 元"
        if deleted.calibrated:
            message += "（之後設定過經費，餘額以那次為準）"
        reply(reply_token, message)
        return True

    if text.startswith("設定會費"):
        parts = text.split()
        plan = parts[1] if len(parts) == 3 else ""
        if plan not in PLAN_FEE_KEYS or not parts[2].isdigit() or int(parts[2]) > MAX_FUND_AMOUNT:
            reply(reply_token, "❌ 格式：設定會費 年繳 7000（方案：年繳、半年繳、季繳）")
            return True
        set_plan_fee(group_id, plan, int(parts[2]))
        reply(reply_token, f"✅ {plan}會費 {int(parts[2]):,} 元（之後新增或續約會員時自動記入經費）")
        return True

    if text.startswith("設定場地"):
        parts = text.split()
        if len(parts) < 2:
            reply(reply_token, "❌ 格式：設定場地 晴天 場地費1040 零打200")
            return True
        name, rest = parts[1], " ".join(parts[2:])
        if name.startswith(("場地費", "零打", "只收零打", "會員免費")):
            reply(reply_token, "❌ 少了場地名稱，格式：設定場地 晴天 場地費1040 零打200")
            return True

        def num(label: str) -> int | None:
            found = re.search(label + r"\s*(\d+)", rest)
            return int(found.group(1)) if found else None

        if max(num("場地費") or 0, num("零打") or 0) > MAX_FUND_AMOUNT:
            reply(reply_token, "❌ 金額太大了，請確認一下")
            return True
        members_included = (False if "只收零打" in rest else True if "會員免費" in rest else None)
        venue = save_venue(group_id, name, court_fee=num("場地費"), casual_price=num("零打"),
                           members_included=members_included)
        reply(reply_token, "✅ 場地已設定\n" + _venue_line(venue)
              + f"\n開團時打「打球+1 {name}」就會用這個場地；活動結束會從經費扣場地費")
        return True

    if text == "場地列表":
        venues = get_venues(group_id)
        reply(reply_token, "🏟 場地列表\n" + "\n".join(_venue_line(v) for v in venues)
              if venues else "還沒有設定場地")
        return True

    if text.startswith("刪除場地"):
        name = text[len("刪除場地"):].strip()
        with db_cursor() as cur:
            was_current = _get_config_text(cur, group_id, "current_venue") == name
        if not name or not delete_venue(group_id, name):
            reply(reply_token, f"找不到場地「{name}」")
            return True
        message = f"✅ 已刪除場地「{name}」"
        if was_current:
            message += "\n📍 這是上次開團用的場地，下次開團記得寫上場地名稱，例如「打球+1 場地名稱」"
        reply(reply_token, message)
        return True
    return False


# ── 帳務群組 ─────────────────────────────────────────────────────
_FINANCE_ONLY_COMMANDS = ("設定場地", "刪除場地", "場地列表", "設定會費", "設定經費")
_CLUB_ONLY_COMMANDS = (
    "已繳", "季繳加入", "半年繳加入", "年繳加入", "會員移除", "年繳移除", "會員全部移除",
    "年繳全部移除", "會員名單", "年繳名單", "管理員加入", "管理員移除", "管理員名單",
    "設定管理員", "取消管理員", "設定團長", "取消團長", "全部清零", "群組帳單", "查帳",
    "打球+", "活動結束", "活動取消",
    "出席統計", "我的出席", "解除綁定",
)


def finance_club_of(chat_id: str) -> str | None:
    """這個群組是哪個社團的帳務群組。"""
    with db_cursor() as cur:
        return _get_config_text(cur, chat_id, "finance_club")


def set_finance_group(chat_id: str, club_id: str) -> None:
    with db_cursor() as cur:
        _set_config(cur, chat_id, "finance_club", club_id)


def remove_finance_group(chat_id: str) -> bool:
    with db_cursor() as cur:
        cur.execute("DELETE FROM config WHERE group_id=%s AND key='finance_club'", (chat_id,))
        return cur.rowcount > 0


def _handle_message(event) -> None:
    user_id = event.source.user_id
    chat_id = get_group_id(event)
    group_id = club_of(chat_id)  # 帳目、設定、會員都用社團的
    linked = group_id != chat_id
    reply_token = event.reply_token
    source_type = event.source.type
    in_group = source_type in ("group", "room")

    is_admin = is_owner(user_id, group_id)  # 超級管理員或這個社團的管理員
    is_super = is_super_admin(user_id)

    # 管理員 @人 +N / -N（要在移除 @ 之前判斷）
    if is_admin and in_group and handle_admin_mention_delta(event, group_id, reply_token):
        return

    text = strip_mentions(event, event.message.text)
    user_name = refresh_user_name(user_id, group_id)

    # ── 二次確認 ─────────────────────────────────────────────────
    if text == "確認":
        confirmed = take_confirmation(chat_id, user_id)
        if confirmed:
            command, payload = confirmed
            if command == "結束並開團":
                end_event(group_id)
                _open_and_reply(group_id, user_id, user_name, payload or None, reply_token,
                                is_admin)
            else:
                _execute_confirmed(command, group_id, reply_token, source_type, chat_id)
        return

    # ── 私訊記帳（超級管理員和管理員）──────────────────────────────
    if source_type == "user" and (is_super or led_clubs(user_id)) and _handle_finance_command(
            text, user_id, reply_token, event.message.text):
        return

    # ── 帳務群組：群組裡的人都能看，管理員才能記帳 ────────────
    fin_club = finance_club_of(chat_id) if in_group else None
    if fin_club:
        if text == "取消帳務群組":
            if is_owner(user_id, fin_club):
                remove_finance_group(chat_id)
                reply(reply_token, "✅ 這個群組不再是帳務群組")
            return
        if _handle_finance_command(text, user_id, reply_token, event.message.text,
                                   group_id=fin_club,
                                   can_write=is_owner(user_id, fin_club)):
            return
        if text.startswith(_CLUB_ONLY_COMMANDS):
            # 帳務群組沒有自己的球友和名單，在這裡做這些事不會動到社團的資料
            reply(reply_token, f"⚠️ 這是帳務群組，這個指令請到「{_group_label(fin_club)}」群組裡打")
            return
    choice = re.fullmatch(r"(設定帳務群組|綁定社團)\s*([0-9]{1,3})?", text)
    choice_command, choice_number = choice.groups() if choice else (None, None)
    if choice_command == "設定帳務群組" and in_group and (is_super or led_clubs(user_id)):
        with db_cursor() as cur:
            own_data = _has_own_data(cur, chat_id)
        if own_data:
            reply(reply_token, "⚠️ 這個群組本身就是社團（有自己的場次或帳目），不能當帳務群組。\n"
                               "請另外開一個新群組，在那裡打「設定帳務群組」")
            return
        club, menu = (None, None) if linked else _club_choice(
            user_id, chat_id, choice_command, choice_number)
        if menu:
            reply(reply_token, menu)
            return
        if club is None:
            reply(reply_token, "⚠️ 這個群組不能當帳務群組（請用一個新開的群組）")
            return
        set_finance_group(chat_id, club)
        reply(reply_token, f"✅ 這個群組是「{_group_label(club)}」的帳務群組\n"
                           "打「經費」看餘額、「盈虧」看今年賺賠、「幫助」看所有指令")
        return

    # ── 所有人 ─────────────────────────────────────────────────
    if text in ("幫助", "help"):
        reply(reply_token, build_help_message(is_admin, is_super, group_id))
        return

    if text == "查帳":
        count, amount = get_balance(user_id, group_id)
        membership = get_membership(user_id, group_id)
        extra = f"（{membership[0]}會員，{membership[2]:%m/%d} 到期）" if membership else ""
        reply(reply_token, f"{user_name} 目前 {count} 次，應繳 {amount} 元{extra}")
        return

    if text == "群組帳單":
        reply(reply_token, build_group_bill(group_id))
        return

    if text == "名單":
        if not is_event_active(group_id):
            reply(reply_token, "目前沒有進行中的活動")
        else:
            reply(reply_token, build_list_message(group_id))
        return

    auto_match = re.fullmatch(r"(?:自動報名\s*(開|關)|(不要自動報名)|(恢復自動報名))", text)
    if auto_match:
        enabled = auto_match.group(1) == "開" or bool(auto_match.group(3))
        mentioned = _mentionees(event)
        if mentioned and is_admin:
            targets = [(m.user_id, refresh_user_name(m.user_id, group_id)) for m in mentioned]
        else:
            targets = [(user_id, user_name)]
        done = [name for uid, name in targets if set_auto_join(group_id, uid, enabled)]
        skipped = [name for uid, name in targets if name not in done]
        lines = []
        if done:
            names = "、".join(fmt_name(n) for n in done)
            lines.append(f"✅ {names} 之後開團會自動列入名單" if enabled else
                         f"✅ {names} 之後開團不會自動列入名單，想打的那場自己 +1（會員一樣免費）")
        if skipped:
            lines.append(f"⚠️ {'、'.join(fmt_name(n) for n in skipped)} 目前不是會員，這個設定只對會員有效")
        reply(reply_token, "\n".join(lines))
        return

    if text in ("會員名單", "年繳名單"):
        reply(reply_token, build_member_list(group_id))
        return

    if text == "出席統計" or text.startswith("出席統計 "):
        year_match = _YEAR_RE.search(text)
        year = int(year_match.group(1)) if year_match else None
        reply(reply_token, build_attendance_message(group_id, year))
        return

    if text == "我的出席":
        reply(reply_token, build_my_attendance(user_id, user_name, group_id))
        return

    if text == "社團公告":
        content = get_announcement(group_id)
        reply(reply_token, format_announcement(content) if content else "目前沒有社團公告")
        return

    if text == "管理員名單":
        lines = ["👑 管理員名單："]
        if ADMIN_ID:
            lines.append(f"  {fmt_name(get_user_name(ADMIN_ID, group_id))}（超級管理員）")
        leader = get_leader(group_id)
        if leader and leader != ADMIN_ID:
            lines.append(f"  {fmt_name(get_user_name(leader, group_id))}（管理員）")
        reply(reply_token, "\n".join(lines))
        return

    # ── 管理員交接（超級管理員或現任管理員）────────────────────────────
    if text.startswith("設定團長"):
        text = "設定管理員" + text[4:]  # 舊的說法也接受
    if text.startswith("設定管理員") and in_group:
        if not is_admin:
            return
        targets = collect_targets(event, "設定管理員", text, user_id, user_name, group_id)
        if len(targets) != 1:
            reply(reply_token, "❌ 請使用「設定管理員 @人」，一次只能指定一位")
            return
        uid, name = targets[0]
        if is_super_admin(uid):
            reply(reply_token, f"⚠️ {fmt_name(name)} 已是超級管理員，不用再設定")
            return
        previous = set_leader(group_id, uid)
        if previous and previous != uid:
            reply(reply_token, f"✅ 管理員已交接給 {fmt_name(name)}"
                               f"（{fmt_name(get_user_name(previous, group_id))} 卸任）")
        else:
            reply(reply_token, f"✅ {fmt_name(name)} 是「{_group_label(group_id)}」的管理員")
        return
    if text in ("取消管理員", "取消團長") and in_group and is_super:
        reply(reply_token, "✅ 已取消管理員" if remove_leader(group_id) else "這個社團目前沒有管理員")
        return

    # ── 超級管理員或社團管理員 ─────────────────────────────────────────
    if is_admin:
        if text == "狀態":
            reply(reply_token, build_status_message(group_id))
            return
        venue_name = find_venue_name(group_id, text)
        if venue_name is not None:
            reply(reply_token, build_venue_detail(group_id, venue_name))
            return
        if text == "全部清零" and in_group:
            if club_has_active_event(group_id):
                reply(reply_token, "⚠️ 還有進行中的活動（包含臨時群組），請先打「活動結束」再清零")
                return
            people, total = _clear_all_balances_summary(group_id)
            if not people:
                reply(reply_token, "目前沒有人有帳目")
                return
            prompt = (f"⚠️ 確定要把「{_group_label(group_id)}」所有人的帳目清為 0 嗎？"
                      f"共 {people} 人、{total:,} 元。\n不會記成收入，社團經費不變；清掉就無法復原。")
            reply(reply_token, request_confirmation(chat_id, user_id, text, prompt=prompt))
            return
        if text == "解除綁定" and in_group:
            if linked and is_event_active(group_id):
                reply(reply_token, "⚠️ 這個群組還有進行中的活動，請先打「活動結束」或「活動取消」")
                return
            if linked and unlink_group(chat_id):
                reply(reply_token, f"✅ 已解除綁定，這個群組之後不再共用「{_group_label(group_id)}」的資料")
            else:
                reply(reply_token, "這個群組沒有綁定任何社團")
            return

    # 綁定臨時群組：超級管理員，或任何社團的管理員（綁到自己帶的社團）
    if choice_command == "綁定社團" and in_group and (is_super or led_clubs(user_id)):
        club, menu = _club_choice(user_id, chat_id, choice_command, choice_number)
        with db_cursor() as cur:
            blocked = _has_own_data(cur, chat_id) or finance_club_of(chat_id)
        if menu and not blocked:
            reply(reply_token, menu)
            return
        if menu:  # 這個群組本來就不能綁：直接說明原因，不用選
            club = next(g for g in groups_for(user_id) if g != chat_id)
        status = link_group(chat_id, club, user_id) if club else "self"
        messages = {
            "ok": f"✅ 這個群組已綁定到「{_group_label(club or '')}」\n"
                  "場地、設定、帳目、會員、出席和經費都共用；這裡開團不會自動列入會員。",
            "self": "找不到可以綁定的社團（這個群組本身就是社團，或還沒有其他社團）",
            "has_data": "⚠️ 這個群組已經有自己的帳目或紀錄，不能綁定到其他社團。"
                        "綁定只適用於新開的臨時群組。",
            "active": "⚠️ 這個群組還有進行中的活動，請先打「活動結束」再綁定",
            "finance": "⚠️ 這個群組是帳務群組，不能當臨時群組。要改用途請先打「取消帳務群組」",
            "is_club": "⚠️ 這個群組已經是其他臨時群組綁定的社團，不能再綁到別的社團",
        }
        reply(reply_token, messages[status])
        return

    # ── 超級管理員 ───────────────────────────────────────────────
    if is_super:
        if text == "全部帳單":
            reply(reply_token, build_all_bills())
            return
        if text == "退出群組" and in_group:
            prompt = None
            if linked and is_event_active(group_id):
                reply(reply_token, "⚠️ 這個群組還有進行中的活動，請先打「活動結束」或「活動取消」")
                return
            if linked:
                prompt = ("⚠️ 確定要讓機器人離開這個臨時群組嗎？會解除綁定，"
                          f"「{_group_label(group_id)}」的帳目與紀錄都會保留。")
            reply(reply_token, request_confirmation(chat_id, user_id, text, prompt=prompt))
            return

    if is_admin and in_group and text.startswith(_FINANCE_ONLY_COMMANDS):
        reply(reply_token, "⚠️ 這個指令要在帳務群組或私訊機器人打，在這裡打不會生效")
        return

    # ── 群組管理員 ───────────────────────────────────────────────
    if is_admin and _handle_admin_command(event, text, user_id, user_name, group_id,
                                          reply_token, in_group):
        return

    # ── 開團、報名、取消 ─────────────────────────────────────────
    if not in_group and text.startswith(("打球+", "今天打球+", "明天打球+", "+", "-")):
        reply(reply_token, "開團和報名請到球友群組裡打，在這裡打不會算")
        return
    # 場地名稱前面沒空格也接受（打球+1光武）；「打球+10」「打球+1+1」不算
    open_match = re.fullmatch(r"打球\+1?(?:\s+(\S+)|([^\s\d+\-]\S*))?", text)
    if open_match and in_group and should_warn_unlinked(chat_id):
        reply(reply_token, "⚠️ 這個群組還沒綁定社團，開團的帳會記在這個群組自己身上。\n"
                           "要共用主群組的場地、設定和帳目，請由管理員先打「綁定社團」；"
                           "確定要獨立使用的話，再打一次「打球+1」就會開團。")
        return
    if open_match:
        _open_and_reply(group_id, user_id, user_name, open_match.group(1) or open_match.group(2),
                        reply_token, is_admin)
        return

    if text in ("今天打球+1", "明天打球+1", "今天打球+", "明天打球+"):
        reply(reply_token, "開團指令已改成「打球+1」")
        return

    if text.startswith("+"):
        n = parse_delta(text, "+")
        if n <= 0:
            reply(reply_token, "❌ 請輸入有效整數（如 +、+5）")
            return
        max_n = get_max_per_action(group_id)
        if n > max_n:
            reply(reply_token, f"⚠️ 單次最多 +{max_n} 次")
            return
        result = add_signup(group_id, user_id, user_name, n)
        reply(reply_token, _signup_reply(group_id, result, user_name, n))
        return

    if text.startswith("-"):
        n = parse_delta(text, "-")
        if n <= 0:
            reply(reply_token, "❌ 請輸入有效整數（如 -、-5）")
            return
        result = remove_signup(group_id, user_id, n)
        reply(reply_token, _minus_reply(group_id, result, user_name, n, self_action=True))
        return


_YEAR_RE = re.compile(r"(?<!\d)(20\d\d)(?!\d)")


def _open_and_reply(group_id: str, user_id: str, user_name: str, venue_name: str | None,
                    reply_token: str, is_admin: bool) -> None:
    result = open_event(group_id, user_id, user_name, venue_name)
    if result.status == "no_venue":
        names = "、".join(v.name for v in get_venues(group_id))
        reply(reply_token, f"找不到場地「{result.venue}」" + (f"，目前有：{names}" if names else ""))
        return
    if result.status == "need_venue":
        options = "／".join(f"打球+1 {v.name}" for v in get_venues(group_id))
        reply(reply_token, f"📍 請寫上場地名稱開團：{options}")
        return
    if result.status == "active":
        opened = datetime.fromtimestamp(result.position, TW).date()
        if is_admin:
            reply(reply_token, request_confirmation(
                _chat_for(group_id) or group_id, user_id, "結束並開團", payload=venue_name or "",
                prompt=f"⚠️ 上一場（{_fmt_day(opened)}開團）還沒結束。\n"
                       "回覆「確認」會先結算上一場（記出席、扣場地費），再開新的一場。"))
        else:
            reply(reply_token, "⚠️ 上一場還沒結束，請管理員打「活動結束」後再開團")
        return
    header = f"🏸 開團囉！{'（' + result.venue + '）' if result.venue else ''}"
    if result.members:
        header += "\n會員已自動列入名單，如果不能來，請提早打 -1，方便安排補位 🙏"
    if result.opener_waitlisted:
        header += f"\n⏳ {fmt_name(_safe(user_name))} 名額已滿，已排入候補"
    if result.trial:
        header += f"\n🎁 {fmt_name(_safe(user_name))} 第一次零打免費！"
    reply(reply_token, build_list_message(group_id, Msg(header), mention_members=True))


def _handle_admin_command(event, text: str, user_id: str, user_name: str, group_id: str,
                          reply_token: str, in_group: bool) -> bool:
    if text.startswith("設定社團公告"):
        # 用原始訊息取內容，才能保留換行
        raw = event.message.text
        content = raw[raw.index("設定社團公告") + len("設定社團公告"):].strip()
        if not content:
            reply(reply_token, "❌ 請在「設定社團公告」後面換行，輸入公告內容")
        elif len(content) > ANNOUNCEMENT_MAX_LENGTH:
            reply(reply_token, f"❌ 公告太長了（{len(content)} 字），最多 {ANNOUNCEMENT_MAX_LENGTH} 字")
        else:
            set_announcement(group_id, content, user_id)
            reply(reply_token, [
                "✅ 社團公告已更新。想設成 LINE 群組公告的話，長按下一則訊息 →「設為公告」",
                format_announcement(content),
            ])
        return True

    if text == "刪除社團公告":
        reply(reply_token, "✅ 已刪除社團公告" if delete_announcement(group_id) else "目前沒有社團公告")
        return True

    if text.startswith("設定單價"):
        value = _parse_int_arg(text)
        if value is None or value < 0:
            reply(reply_token, "❌ 格式錯誤，請輸入：設定單價 數字")
        else:
            set_price(group_id, value)
            reply(reply_token, f"✅ 單價已設定為 {value} 元（下次開團開始適用）")
        return True

    if text.startswith("設定報名人數上限"):
        value = _parse_int_arg(text)
        if value is None or value <= 0:
            reply(reply_token, "❌ 格式錯誤，請輸入：設定報名人數上限 數字")
            return True
        result = set_signup_limit(group_id, value)
        if result.status == "below_members":
            reply(reply_token, f"⚠️ 目前有 {result.members} 位會員，上限不能低於 {result.members} 人")
            return True
        base = Msg(f"✅ 報名人數上限已設定為 {value} 人")
        if result.promoted:
            reply(reply_token, build_list_message(group_id, _promoted_header(result.promoted, base)))
        else:
            reply(reply_token, base)
        return True

    if text.startswith("設定活動時間"):
        reply(reply_token, "活動已改成不會自動結束，打完球請打「活動結束」")
        return True

    if text == "活動取消":
        reply(reply_token, request_confirmation(_chat_for(group_id) or group_id, user_id, "活動取消"))
        return True

    if text == "活動結束":
        charged = _end_event(group_id)
        if charged is None:
            reply(reply_token, "目前沒有進行中的活動")
        elif charged:
            reply(reply_token, "✅ 活動已結束")
        else:
            reply(reply_token, "✅ 活動已結束\n⚠️ 這場沒有指定場地，沒有扣場地費。"
                               "請在私訊或帳務群組用「支出 金額 場地費」補記")
        return True

    if text.startswith("已繳"):
        targets = collect_targets(event, "已繳", text, user_id, user_name, group_id)
        if not targets:
            reply(reply_token, "❌ 請使用「已繳 @人」格式（可一次 @多人，自己用「我」）")
            return True
        received = sum(mark_paid(uid, group_id, user_id) for uid, _ in targets)
        names = ", ".join(fmt_name(n) for _, n in targets)
        extra = f"\n💰 收到 {received:,} 元，已記入社團經費" if received else ""
        reply(reply_token, f"✅ 已清除 {names} 的帳目（目前 0 次）{extra}")
        return True

    for plan in ("半年繳", "季繳", "年繳"):
        command = plan + "加入"
        if text.startswith(command):
            year_match = _YEAR_RE.search(text[len(command):])
            year = int(year_match.group(1)) if year_match else None
            cleaned = _YEAR_RE.sub("", text) if year_match else text
            targets = collect_targets(event, command, cleaned, user_id, user_name, group_id)
            if not targets:
                reply(reply_token, f"❌ 請使用「{command} @人」格式（可一次 @多人，自己用「我」）")
                return True
            lines = []
            for uid, name in targets:
                result = add_member(group_id, uid, name, plan, year)
                if result.status == "limit":
                    lines.append(f"⚠️ {fmt_name(name)}：會員已達上限（{result.count}/{result.limit}）")
                elif result.status == "covered":
                    lines.append(f"⚠️ {fmt_name(name)}：會員資格已到 {result.end:%Y/%m/%d}，不需再登記")
                else:
                    action = "續約" if result.renewed else "加入"
                    lines.append(f"✅ {fmt_name(name)} {plan}{action}："
                                 f"{fmt_period(result.start, result.end)}")
            if any(line.startswith("✅") for line in lines):
                lines.append("（從下一場開始列入名單）")
            reply(reply_token, "\n".join(lines))
            return True

    if text.startswith("會員移除") or text.startswith("年繳移除"):
        command = text[:4]
        targets = collect_targets(event, command, text, user_id, user_name, group_id)
        if not targets:
            reply(reply_token, "❌ 請使用「會員移除 @人」格式（可一次 @多人，自己用「我」）")
            return True
        results = [(name, remove_member(group_id, uid)) for uid, name in targets]
        removed = [name for name, fee in results if fee is not None]
        missing = [name for name, fee in results if fee is None]
        reverted = sum(fee or 0 for _, fee in results)
        lines = []
        if removed:
            lines.append(f"✅ 已將 {', '.join(fmt_name(n) for n in removed)} 移出會員")
        if reverted:
            lines.append(f"↩️ 今天記的會費 {reverted:,} 元已取消（視為加錯）")
        if missing:
            lines.append(f"⚠️ {', '.join(fmt_name(n) for n in missing)} 不是會員")
        reply(reply_token, "\n".join(lines))
        return True

    if text in ("會員全部移除", "年繳全部移除"):
        reply(reply_token, request_confirmation(_chat_for(group_id) or group_id, user_id, "會員全部移除"))
        return True

    if text.startswith(("管理員加入", "管理員移除")) and in_group:
        reply(reply_token, "現在每個社團只有一位管理員：\n"
                           "「設定管理員 @人」交接給他（原本的管理員會卸任）；"
                           "「取消管理員」只有超級管理員能用")
        return True

    return False


@handler.add(MemberJoinedEvent)
def handle_member_joined(event) -> None:
    """新成員加入群組：歡迎並貼出社團公告。"""
    try:
        ensure_schema()
        if is_duplicate_event(event):
            return
        group_id = club_of(get_group_id(event))  # 臨時群組用社團的公告
        members = [m.user_id for m in (event.joined.members or []) if getattr(m, "user_id", None)]
        if not members:
            return
        mentions = {f"n{i}": uid for i, uid in enumerate(members)}
        who = "、".join("{" + key + "}" for key in mentions)
        lines = [f"👋 歡迎 {who} 加入！"]
        content = get_announcement(group_id)
        if content:
            lines += ["", format_announcement(_safe(content))]
        lines += ["", "輸入「幫助」查看機器人指令"]
        reply(event.reply_token, Msg("\n".join(lines), mentions))
    except Exception:
        log.exception("Error while welcoming new members")


@handler.add(LeaveEvent)
def handle_leave(event) -> None:
    """機器人被移出群組：資料保留，只是不再列在「管理群組」裡。重新加入就恢復。"""
    try:
        ensure_schema()
        with db_cursor() as cur:
            _set_config(cur, get_group_id(event), "bot_left", "1")
    except Exception:
        log.exception("Error while handling leave")


@handler.add(JoinEvent)
def handle_join(event) -> None:
    try:
        ensure_schema()
        _mark_bot_present(get_group_id(event))
    except Exception:
        log.exception("Error while handling join")
    _safe_reply(
        event.reply_token,
        "大家好！我是記帳機器人，專門用來管理球場活動報名和記帳。\n\n"
        "有任何問題請輸入「幫助」查看完整指令列表！",
    )


# ══════════════════════════════════════════════════════════════════
# HTTP 路由
# ══════════════════════════════════════════════════════════════════

@asynccontextmanager
async def lifespan(_app: FastAPI):
    await run_in_threadpool(init_tables)
    await run_in_threadpool(get_bot_user_id)
    yield


app = FastAPI(lifespan=lifespan)


@app.get("/")
@app.head("/")
async def health_check() -> str:
    # cron-job.org 定時 ping：讓 Render 不休眠，順便執行每日工作
    await run_in_threadpool(note_ping)
    await run_in_threadpool(run_daily_tasks)
    return "OK"


@app.get("/me")
async def bot_me() -> dict:
    return {"bot_user_id": await run_in_threadpool(get_bot_user_id)}


@app.head("/callback")
async def callback_head() -> str:
    return "OK"


@app.post("/callback")
async def callback(request: Request) -> Response:
    body = (await request.body()).decode()
    signature = request.headers.get("X-Line-Signature", "")
    try:
        # 在背景執行緒處理，等 LINE API 或資料庫時不會擋住其他訊息
        await run_in_threadpool(handler.handle, body, signature)
    except InvalidSignatureError:
        log.warning("Invalid webhook signature")
        return Response("Invalid signature", status_code=400)
    except Exception:
        log.exception("Webhook error")
    return Response("OK")
