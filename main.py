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
from linebot.v3.webhooks import JoinEvent, MessageEvent, TextMessageContent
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
DEFAULT_EVENT_HOURS = 30
DEFAULT_MAX_PER_ACTION = 10
PROFILE_REFRESH_SECONDS = 86400
WAITLIST_SIZE = 2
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

line_bot_api = MessagingApi(ApiClient(Configuration(access_token=CHANNEL_ACCESS_TOKEN)))
handler = WebhookHandler(CHANNEL_SECRET)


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
        if conn is not None:
            pool.putconn(conn, close=bool(conn.closed))
        _conn_slots.release()


def _lock_group(cur, group_id: str) -> None:
    """同一個群組的帳務動作排隊執行，避免同時報名造成超額。交易結束時自動解鎖。"""
    cur.execute("SELECT pg_advisory_xact_lock(1001, hashtext(%s))", (group_id,))


# 設定值的鍵只會是程式裡的常數，不會來自使用者輸入（避免 SQL injection）
_CONFIG_KEYS = {"price", "signup_limit", "event_duration", "max_per_action", "fetch_interval"}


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


def get_max_per_action() -> int:
    with db_cursor() as cur:
        return _get_config_int(cur, "default", "max_per_action", DEFAULT_MAX_PER_ACTION)


def set_event_duration(group_id: str, hours: int) -> None:
    """只影響這個群組。"""
    with db_cursor() as cur:
        _set_config(cur, group_id, "event_duration", hours)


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
            "SELECT user_id FROM users WHERE name=%s AND group_id=%s", (name, group_id)
        )
        row = cur.fetchone()
    return row[0] if row else None


def fetch_profile_name(user_id: str, group_id: str) -> str | None:
    """從 LINE 取得顯示名稱（群組成員 API 不需要加好友）。"""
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
    """維持舊版顯示習慣：4 個字以內不加 @。"""
    return name if len(name) <= 4 else f"@{name}"


# ══════════════════════════════════════════════════════════════════
# 權限
# ══════════════════════════════════════════════════════════════════

def is_super_admin(user_id: str) -> bool:
    return bool(ADMIN_ID) and user_id == ADMIN_ID


def is_group_admin(user_id: str, group_id: str) -> bool:
    if is_super_admin(user_id):
        return True
    with db_cursor() as cur:
        cur.execute(
            "SELECT 1 FROM group_admins WHERE group_id=%s AND user_id=%s", (group_id, user_id)
        )
        return cur.fetchone() is not None


def add_group_admin(group_id: str, user_id: str, name: str, added_by: str) -> None:
    with db_cursor() as cur:
        cur.execute(
            """
            INSERT INTO group_admins (group_id, user_id, name, added_by, added_at)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (group_id, user_id) DO UPDATE SET name = EXCLUDED.name
            """,
            (group_id, user_id, name, added_by, now_ts()),
        )


def remove_group_admin(group_id: str, user_id: str) -> bool:
    with db_cursor() as cur:
        cur.execute(
            "DELETE FROM group_admins WHERE group_id=%s AND user_id=%s", (group_id, user_id)
        )
        return cur.rowcount > 0


def get_group_admins(group_id: str) -> list[tuple[str, str]]:
    with db_cursor() as cur:
        cur.execute(
            "SELECT user_id, name FROM group_admins WHERE group_id=%s ORDER BY added_at",
            (group_id,),
        )
        return cur.fetchall()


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
        if active:
            cur.execute(
                "UPDATE members SET plan=%s, end_date=%s, name=%s "
                "WHERE group_id=%s AND user_id=%s",
                (plan, end, name, group_id, user_id),
            )
            return MemberResult("ok", start=start, end=end, renewed=True)
        cur.execute(
            """
            INSERT INTO members (group_id, user_id, name, plan, start_date, end_date)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (group_id, user_id) DO UPDATE SET
                name = EXCLUDED.name, plan = EXCLUDED.plan,
                start_date = EXCLUDED.start_date, end_date = EXCLUDED.end_date,
                reminded_before = NULL, reminded_last_day = NULL
            """,
            (group_id, user_id, name, plan, start, end),
        )
        return MemberResult("ok", start=start, end=end)


def remove_member(group_id: str, user_id: str) -> bool:
    with db_cursor() as cur:
        cur.execute("DELETE FROM members WHERE group_id=%s AND user_id=%s", (group_id, user_id))
        return cur.rowcount > 0


def remove_all_members(group_id: str) -> int:
    with db_cursor() as cur:
        cur.execute("DELETE FROM members WHERE group_id=%s", (group_id,))
        return cur.rowcount


def get_members(group_id: str) -> list[tuple[str, str, str, date, date]]:
    """有效或尚未開始的會員：(user_id, name, plan, start, end)。"""
    with db_cursor() as cur:
        cur.execute(
            """
            SELECT m.user_id, COALESCE(NULLIF(u.name, ''), m.name), m.plan,
                   m.start_date, m.end_date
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


def _paid_units(count: int, member_slot: bool) -> int:
    """要收費的人次：會員本人那一位免費，其餘照單價。"""
    return max(count - (1 if member_slot and count >= 1 else 0), 0)


def _active_event(cur, group_id: str, now: int) -> tuple[int, int] | None:
    """回傳進行中活動的 (expires_at, price)，沒有就回傳 None。"""
    cur.execute("SELECT expires_at, price FROM events WHERE group_id=%s", (group_id,))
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


def _add_units(cur, group_id: str, user_id: str, name: str, n: int, price: int) -> int:
    """把某人在名單上的人數 +n 並記帳，回傳加完後的人數。"""
    cur.execute(
        "SELECT count, member_slot FROM signups WHERE user_id=%s AND group_id=%s",
        (user_id, group_id),
    )
    row = cur.fetchone()
    current, slot = (row[0] or 0, row[1]) if row else (0, False)
    new = current + n
    if row is None:
        cur.execute(
            "INSERT INTO signups (user_id, group_id, name, count, signup_time) "
            "VALUES (%s, %s, %s, %s, %s)",
            (user_id, group_id, name, new, now_ts()),
        )
    elif current == 0:
        # 會員讓出名額後再回來：排到名單最後
        cur.execute(
            "UPDATE signups SET count=%s, seq=nextval(pg_get_serial_sequence('signups','seq')) "
            "WHERE user_id=%s AND group_id=%s",
            (new, user_id, group_id),
        )
    else:
        cur.execute(
            "UPDATE signups SET count=%s WHERE user_id=%s AND group_id=%s",
            (new, user_id, group_id),
        )
    paid = _paid_units(new, slot) - _paid_units(current, slot)
    _charge(cur, user_id, group_id, name, n, paid * price)
    return new


def _promote_waitlist(cur, group_id: str, price: int, limit: int) -> list[tuple[str, str]]:
    """有空位就依序讓候補遞補。"""
    promoted = []
    total = _event_total(cur, group_id)
    while total < limit:
        cur.execute(
            "DELETE FROM waitlist WHERE ctid = (SELECT ctid FROM waitlist WHERE group_id=%s "
            "ORDER BY seq LIMIT 1) RETURNING user_id, name",
            (group_id,),
        )
        row = cur.fetchone()
        if not row:
            break
        _add_units(cur, group_id, row[0], row[1], 1, price)
        promoted.append((row[0], row[1]))
        total += 1
    return promoted


def _waitlist_position(cur, group_id: str, user_id: str) -> int:
    cur.execute(
        "SELECT user_id FROM waitlist WHERE group_id=%s ORDER BY seq", (group_id,)
    )
    ids = [r[0] for r in cur.fetchall()]
    return ids.index(user_id) + 1 if user_id in ids else 0


def open_event(group_id: str, user_id: str, name: str) -> SignupResult:
    """開團：有效會員自動上名單（免費）；開團者不是會員就報名 1 人，額滿則進候補。"""
    now = now_ts()
    today = today_tw()
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        active = _active_event(cur, group_id, now)
        if active:
            return SignupResult("active", remaining_hours=(active[0] - now) // 3600)
        price = _get_config_int(cur, group_id, "price", DEFAULT_PRICE)
        hours = _get_config_int(cur, group_id, "event_duration", DEFAULT_EVENT_HOURS)
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        for table in ("signups", "waitlist", "events"):
            cur.execute(f"DELETE FROM {table} WHERE group_id=%s", (group_id,))
        cur.execute(
            "INSERT INTO events (group_id, started_at, expires_at, price) VALUES (%s, %s, %s, %s)",
            (group_id, now, now + hours * 3600, price),
        )
        cur.execute(
            """
            SELECT m.user_id, COALESCE(NULLIF(u.name, ''), m.name)
            FROM members m
            LEFT JOIN users u ON u.user_id = m.user_id AND u.group_id = m.group_id
            WHERE m.group_id = %s AND m.start_date <= %s AND m.end_date >= %s
            ORDER BY m.start_date, m.user_id
            """,
            (group_id, today, today),
        )
        members = cur.fetchall()
        for uid, mname in members:
            cur.execute(
                "INSERT INTO signups (user_id, group_id, name, count, signup_time, member_slot) "
                "VALUES (%s, %s, %s, 1, %s, TRUE)",
                (uid, group_id, mname or "", now),
            )
            _charge(cur, uid, group_id, mname or "", 1, 0)
        result = SignupResult("ok", limit=limit, members=members, first_signup=True)
        if user_id not in {m[0] for m in members}:
            if len(members) < limit:
                _add_units(cur, group_id, user_id, name, 1, price)
            else:
                cur.execute(
                    "INSERT INTO waitlist (group_id, user_id, name) VALUES (%s, %s, %s)",
                    (group_id, user_id, name),
                )
                result.opener_waitlisted = True
        result.total = _event_total(cur, group_id)
        return result


def add_signup(group_id: str, user_id: str, name: str, n: int) -> SignupResult:
    """報名 +n。人數不夠時：本來不在名單上的人 +1 可以進候補（最多 2 位）。"""
    now = now_ts()
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        active = _active_event(cur, group_id, now)
        if not active:
            return SignupResult("no_event")
        price = active[1]
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        total = _event_total(cur, group_id)
        cur.execute(
            "SELECT count FROM signups WHERE user_id=%s AND group_id=%s", (user_id, group_id)
        )
        row = cur.fetchone()
        current = row[0] if row else 0
        if total + n > limit:
            if n != 1 or current > 0:
                return SignupResult("full", total=total, limit=limit)
            position = _waitlist_position(cur, group_id, user_id)
            if position:
                return SignupResult("already_waitlisted", total=total, limit=limit,
                                    position=position)
            cur.execute("SELECT COUNT(*) FROM waitlist WHERE group_id=%s", (group_id,))
            if cur.fetchone()[0] >= WAITLIST_SIZE:
                return SignupResult("waitlist_full", total=total, limit=limit)
            cur.execute(
                "INSERT INTO waitlist (group_id, user_id, name) VALUES (%s, %s, %s)",
                (group_id, user_id, name),
            )
            return SignupResult("waitlisted", total=total, limit=limit,
                                position=_waitlist_position(cur, group_id, user_id))
        cur.execute("DELETE FROM waitlist WHERE group_id=%s AND user_id=%s", (group_id, user_id))
        new = _add_units(cur, group_id, user_id, name, n, price)
        return SignupResult("ok", total=total + n, limit=limit,
                            first_signup=current == 0, user_count=new)


def remove_signup(group_id: str, user_id: str, n: int) -> SignupResult:
    """扣次數 -n。候補的人 -1 就退出候補；有空位時候補自動遞補。"""
    now = now_ts()
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        active = _active_event(cur, group_id, now)
        if not active:
            return SignupResult("no_event")
        price = active[1]
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        cur.execute(
            "SELECT count, member_slot FROM signups WHERE user_id=%s AND group_id=%s",
            (user_id, group_id),
        )
        row = cur.fetchone()
        current, slot = (row[0] or 0, row[1]) if row else (0, False)
        if current == 0:
            cur.execute(
                "DELETE FROM waitlist WHERE group_id=%s AND user_id=%s", (group_id, user_id)
            )
            if cur.rowcount:
                return SignupResult("left_waitlist", total=_event_total(cur, group_id),
                                    limit=limit)
            return SignupResult("not_signed_up")
        if n > current:
            return SignupResult("insufficient", user_count=current)
        new = current - n
        if new == 0 and not slot:
            cur.execute(
                "DELETE FROM signups WHERE user_id=%s AND group_id=%s", (user_id, group_id)
            )
        else:
            # 會員讓出名額時保留這一列，之後 +1 回來仍算本人（免費）
            cur.execute(
                "UPDATE signups SET count=%s WHERE user_id=%s AND group_id=%s",
                (new, user_id, group_id),
            )
        paid = _paid_units(new, slot) - _paid_units(current, slot)
        _charge(cur, user_id, group_id, "", -n, paid * price)
        promoted = _promote_waitlist(cur, group_id, price, limit)
        return SignupResult("ok", total=_event_total(cur, group_id), limit=limit,
                            user_count=new, promoted=promoted)


@dataclass
class LimitResult:
    status: str  # ok / below_members
    members: int = 0
    promoted: list[tuple[str, str]] = field(default_factory=list)


def set_signup_limit(group_id: str, limit: int) -> LimitResult:
    """上限不能低於會員人數；調高時候補自動遞補。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        members = _member_count(cur, group_id, today_tw())
        if limit < members:
            return LimitResult("below_members", members=members)
        _set_config(cur, group_id, "signup_limit", limit)
        active = _active_event(cur, group_id, now_ts())
        promoted = _promote_waitlist(cur, group_id, active[1], limit) if active else []
        return LimitResult("ok", members=members, promoted=promoted)


def is_event_active(group_id: str) -> bool:
    with db_cursor() as cur:
        return _active_event(cur, group_id, now_ts()) is not None


def get_event_remaining_hours(group_id: str) -> int:
    now = now_ts()
    with db_cursor() as cur:
        active = _active_event(cur, group_id, now)
    return (active[0] - now) // 3600 if active else 0


def end_event(group_id: str) -> bool:
    """提早結束活動。帳目保留，只清掉本次名單與候補。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        if not _active_event(cur, group_id, now_ts()):
            return False
        for table in ("signups", "waitlist", "events"):
            cur.execute(f"DELETE FROM {table} WHERE group_id=%s", (group_id,))
        return True


def get_balance(user_id: str, group_id: str) -> tuple[int, int]:
    """回傳 (累積次數, 應繳金額)。"""
    with db_cursor() as cur:
        cur.execute(
            "SELECT count, amount FROM users WHERE user_id=%s AND group_id=%s",
            (user_id, group_id),
        )
        row = cur.fetchone()
    return (row[0] or 0, row[1] or 0) if row else (0, 0)


def mark_paid(user_id: str, group_id: str) -> None:
    with db_cursor() as cur:
        cur.execute(
            "UPDATE users SET count=0, amount=0 WHERE user_id=%s AND group_id=%s",
            (user_id, group_id),
        )


def reset_group(group_id: str) -> None:
    """重置全部：清空帳目、活動、候補與設定。管理員與會員名單保留。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        cur.execute("UPDATE users SET count=0, amount=0 WHERE group_id=%s", (group_id,))
        for table in ("signups", "waitlist", "events", "config"):
            cur.execute(f"DELETE FROM {table} WHERE group_id=%s", (group_id,))


_GROUP_TABLES = ("users", "signups", "waitlist", "events", "config", "yearly_members",
                 "members", "group_admins")


def clear_group_data(group_id: str) -> None:
    """退出群組前清除這個群組的所有資料。"""
    with db_cursor(transaction=True) as cur:
        for table in _GROUP_TABLES:  # 表名是常數
            cur.execute(f"DELETE FROM {table} WHERE group_id=%s", (group_id,))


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
                       mention_members: bool = False) -> Msg:
    with db_cursor() as cur:
        cur.execute(
            """
            SELECT s.user_id, COALESCE(NULLIF(u.name, ''), s.name), s.count, s.member_slot,
                   m.plan
            FROM signups s
            LEFT JOIN users u ON u.user_id = s.user_id AND u.group_id = s.group_id
            LEFT JOIN members m ON m.user_id = s.user_id AND m.group_id = s.group_id
            WHERE s.group_id = %s AND s.count > 0
            ORDER BY s.seq
            """,
            (group_id,),
        )
        rows = cur.fetchall()
        cur.execute(
            """
            SELECT w.user_id, COALESCE(NULLIF(u.name, ''), w.name)
            FROM waitlist w
            LEFT JOIN users u ON u.user_id = w.user_id AND u.group_id = w.group_id
            WHERE w.group_id = %s ORDER BY w.seq
            """,
            (group_id,),
        )
        waiting = cur.fetchall()
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)

    mentions = dict(header.mentions) if header else {}
    lines = [header.text, ""] if header else []
    total = sum(r[2] for r in rows)
    lines.append(f"🏸 打球名單（{total}/{limit}，剩 {max(limit - total, 0)} 位）：")
    if not rows:
        lines.append("  目前無人報名")
    for idx, (uid, name, count, slot, plan) in enumerate(rows, 1):
        name = _safe(resolve_display_name(uid, group_id, name))
        if mention_members and slot:
            key = f"m{len(mentions)}"
            mentions[key] = uid
            shown = "{" + key + "}"
        else:
            shown = fmt_name(name)
        tag = f" [{plan or '會員'}]" if slot else ""
        lines.append(f"{idx}. {shown} ({count}人){tag}")
    if waiting:
        lines.append(f"⏳ 候補（{len(waiting)}/{WAITLIST_SIZE}）：")
        for idx, (uid, name) in enumerate(waiting, 1):
            lines.append(f"  {idx}. {fmt_name(_safe(resolve_display_name(uid, group_id, name)))}")
    elif total >= limit:
        lines.append(f"⏳ 候補（0/{WAITLIST_SIZE}）：額滿後 +1 可排候補")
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
        return group_id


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
    for uid, name, plan, start, end in rows:
        name = resolve_display_name(uid, group_id, name)
        note = "（尚未開始）" if start > today else ""
        lines.append(f"  {fmt_name(name)} {plan} {fmt_period(start, end)}{note}")
    return "\n".join(lines)


def build_status_message(group_id: str) -> str:
    with db_cursor() as cur:
        cur.execute("SELECT pg_database_size(current_database())")
        size_mb = cur.fetchone()[0] / (1024 * 1024)
        cur.execute("SELECT COUNT(*) FROM users WHERE group_id=%s", (group_id,))
        user_count = cur.fetchone()[0]
        price = _get_config_int(cur, group_id, "price", DEFAULT_PRICE)
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        hours = _get_config_int(cur, group_id, "event_duration", DEFAULT_EVENT_HOURS)
        members = _member_count(cur, group_id, today_tw())
        active = _active_event(cur, group_id, now_ts())
        total = _event_total(cur, group_id) if active else 0
    remaining = (active[0] - now_ts()) // 3600 if active else 0
    msg = (
        "📊 系統狀態：\n\n"
        f"💾 資料庫使用：{size_mb:.1f} MB\n\n"
        "👥 目前群組：\n"
        f"   活動：{'已開啟（剩餘 ' + str(remaining) + ' 小時）' if active else '未開啟'}\n"
        f"   報名人數：{total} / {limit} 人\n"
        f"   會員：{members} 人\n"
        f"   登記用戶：{user_count} 人\n"
        f"   目前單價：{price} 元\n"
        f"   活動時間：{hours} 小時"
    )
    if size_mb > 450:
        msg += "\n\n⚠️ 警告：資料庫使用量接近免費方案上限（500 MB）！"
    return msg


def build_help_message(is_admin: bool, is_super: bool) -> str:
    max_n = get_max_per_action()
    lines = [
        "📋 記帳機器人指令：",
        "",
        "【指令】",
        "打球+1：開團（會員自動列入名單）",
        f"+ / +N：報名（單次最多 {max_n} 次；額滿時 +1 排候補）",
        "- / -N：取消（會員 -1 讓出名額；候補 -1 退出候補）",
        "查帳：查看自己的帳目",
        "群組帳單：查看當前群組所有欠款",
        "名單：查看本次報名名單",
        "會員名單：查看會員與到期日",
        "管理員名單：查看本群組管理員",
    ]
    if is_admin:
        lines += [
            "",
            "【管理員指令】",
            "設定單價 [數字]（下次開團開始適用）",
            "設定報名人數上限 [數字]（不能低於會員人數）",
            "設定活動時間 [小時]",
            "@人 +N / -N：替他人記錄",
            "已繳 @人：清除帳目（可一次 @多人，自己用「我」）",
            "季繳加入 / 半年繳加入 / 年繳加入 @人 [年份]：登記會員",
            "會員移除 @人：提早移出會員",
            "會員全部移除：移除所有會員（需確認）",
            "管理員加入 / 管理員移除 @人：管理本群組管理員",
            "活動結束：提早結束活動",
        ]
    if is_super:
        lines += [
            "",
            "【超級管理員指令】",
            "重置全部：清除本群組所有紀錄資料（需確認）",
            "全部帳單：查看所有群組的欠款",
            "退出群組：清除資料並退出（需確認）",
            "狀態：查看系統狀態",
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


def reply(reply_token: str, msg: Msg | str) -> None:
    line_bot_api.reply_message(
        ReplyMessageRequest(reply_token=reply_token, messages=[_to_line_message(msg)])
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
        cur.execute("SELECT group_id FROM events WHERE expires_at <= %s", (now,))
        for (group_id,) in cur.fetchall():
            for table in ("signups", "waitlist", "events"):
                cur.execute(f"DELETE FROM {table} WHERE group_id=%s", (group_id,))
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
    mention = getattr(event.message, "mention", None)
    if mention and getattr(mention, "mentionees", None):
        spans = sorted(
            (m for m in mention.mentionees
             if getattr(m, "index", None) is not None and getattr(m, "length", None)),
            key=lambda m: m.index, reverse=True,
        )
        for m in spans:
            text = text[:m.index] + text[m.index + m.length:]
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
    for m in sorted(targets, key=lambda m: getattr(m, "index", 0) or 0, reverse=True):
        if getattr(m, "index", None) is not None and getattr(m, "length", None):
            rest = rest[:m.index] + rest[m.index + m.length:]
    rest = rest.strip()
    if not rest.startswith(("+", "-")):
        return False
    sign = rest[0]
    n = parse_delta(rest, sign)
    if n <= 0:
        return False

    fallback = ""
    if getattr(target, "index", None) is not None and getattr(target, "length", None):
        fallback = raw[target.index:target.index + target.length].lstrip("@").strip()
    target_name = refresh_user_name(target.user_id, group_id, fallback)

    if sign == "+":
        result = add_signup(group_id, target.user_id, target_name, n)
        reply(reply_token, _signup_reply(group_id, result, target_name, n))
    else:
        result = remove_signup(group_id, target.user_id, n)
        reply(reply_token, _minus_reply(group_id, result, target_name, n, self_action=False))
    return True


def _parse_int_arg(text: str) -> int | None:
    try:
        return int(text.split()[-1])
    except (ValueError, IndexError):
        return None


# ── 二次確認 ───────────────────────────────────────────────────────

_pending: dict[tuple[str, str], tuple[str, int]] = {}
_pending_lock = threading.Lock()

CONFIRM_PROMPTS = {
    "重置全部": "這會清除本群組所有人的帳目、活動與設定（管理員與會員名單保留）",
    "退出群組": "這會清除本群組所有資料，並讓機器人退出群組",
    "會員全部移除": "這會移除本群組所有會員",
}


def request_confirmation(group_id: str, user_id: str, command: str) -> str:
    with _pending_lock:
        _pending[(group_id, user_id)] = (command, now_ts() + CONFIRM_SECONDS)
    return (f"⚠️ 確定要「{command}」嗎？{CONFIRM_PROMPTS[command]}。\n"
            f"請在 {CONFIRM_SECONDS} 秒內回覆「確認」。")


def take_confirmation(group_id: str, user_id: str) -> str | None:
    with _pending_lock:
        item = _pending.pop((group_id, user_id), None)
    if item and item[1] >= now_ts():
        return item[0]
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
        _handle_message(event)
    except DatabaseUnavailable as e:
        log.error("DB unavailable while handling message: %s", e)
        _safe_reply(reply_token, "❌ 資料庫暫時無法連線，請稍後再試")
    except Exception:
        log.exception("Error while handling message")
        _safe_reply(reply_token, "❌ 發生錯誤，請稍後再試")


def _safe_reply(reply_token: str, text: str) -> None:
    try:
        reply(reply_token, text)
    except Exception:
        log.exception("Reply failed")


def _execute_confirmed(command: str, group_id: str, reply_token: str, source_type: str) -> None:
    if command == "重置全部":
        reset_group(group_id)
        reply(reply_token, "✅ 已清除本群組所有紀錄資料（管理員與會員名單保留）")
    elif command == "會員全部移除":
        count = remove_all_members(group_id)
        reply(reply_token, f"✅ 已移除全部 {count} 位會員" if count else "👥 目前沒有會員")
    elif command == "退出群組":
        reply(reply_token, "👋 已清除所有資料，即將退出群組...")
        clear_group_data(group_id)
        if source_type == "group":
            line_bot_api.leave_group(group_id)
        else:
            line_bot_api.leave_room(group_id)


def _handle_message(event) -> None:
    user_id = event.source.user_id
    group_id = get_group_id(event)
    reply_token = event.reply_token
    source_type = event.source.type
    in_group = source_type in ("group", "room")

    is_admin = is_group_admin(user_id, group_id)
    is_super = is_super_admin(user_id)

    # 管理員 @人 +N / -N（要在移除 @ 之前判斷）
    if is_admin and in_group and handle_admin_mention_delta(event, group_id, reply_token):
        return

    text = strip_mentions(event, event.message.text)
    user_name = refresh_user_name(user_id, group_id)

    # ── 二次確認 ─────────────────────────────────────────────────
    if text == "確認":
        command = take_confirmation(group_id, user_id)
        if command:
            _execute_confirmed(command, group_id, reply_token, source_type)
        return

    # ── 所有人 ─────────────────────────────────────────────────
    if text in ("幫助", "help"):
        reply(reply_token, build_help_message(is_admin, is_super))
        return

    if text == "查帳":
        count, amount = get_balance(user_id, group_id)
        membership = get_membership(user_id, group_id)
        extra = f"（{membership[0]}會員，{membership[2]:%m/%d} 到期）" if membership else ""
        reply(reply_token, f"@{user_name} 目前 {count} 次，應繳 {amount} 元{extra}")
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

    if text in ("會員名單", "年繳名單"):
        reply(reply_token, build_member_list(group_id))
        return

    if text == "管理員名單":
        lines = ["👑 管理員名單："]
        if ADMIN_ID:
            lines.append(f"  {fmt_name(get_user_name(ADMIN_ID, group_id))}（超級管理員）")
        for uid, name in get_group_admins(group_id):
            if uid != ADMIN_ID:
                lines.append(f"  {fmt_name(name or uid[-4:])}")
        reply(reply_token, "\n".join(lines))
        return

    # ── 超級管理員 ───────────────────────────────────────────────
    if is_super:
        if text == "狀態":
            reply(reply_token, build_status_message(group_id))
            return
        if text == "全部帳單":
            reply(reply_token, build_all_bills())
            return
        if text == "重置全部" or (text == "退出群組" and in_group):
            reply(reply_token, request_confirmation(group_id, user_id, text))
            return

    # ── 群組管理員 ───────────────────────────────────────────────
    if is_admin and _handle_admin_command(event, text, user_id, user_name, group_id,
                                          reply_token, in_group):
        return

    # ── 開團、報名、取消 ─────────────────────────────────────────
    if text in ("打球+1", "打球+"):
        result = open_event(group_id, user_id, user_name)
        if result.status == "active":
            reply(reply_token,
                  f"⚠️ 活動進行中，請等待結束後再開團（剩餘 {result.remaining_hours} 小時）")
            return
        header = "🏸 開團囉！"
        if result.members:
            header += "會員已自動列入名單，不能來的請打 -1 讓出名額"
        if result.opener_waitlisted:
            header += f"\n⏳ {fmt_name(_safe(user_name))} 名額已滿，已排入候補"
        reply(reply_token, build_list_message(group_id, Msg(header), mention_members=True))
        return

    if text in ("今天打球+1", "明天打球+1", "今天打球+", "明天打球+"):
        reply(reply_token, "開團指令已改成「打球+1」")
        return

    if text.startswith("+"):
        n = parse_delta(text, "+")
        if n <= 0:
            reply(reply_token, "❌ 請輸入有效整數（如 +、+5）")
            return
        max_n = get_max_per_action()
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


def _handle_admin_command(event, text: str, user_id: str, user_name: str, group_id: str,
                          reply_token: str, in_group: bool) -> bool:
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
        value = _parse_int_arg(text)
        if value is None or value <= 0:
            reply(reply_token, "❌ 格式錯誤，請輸入：設定活動時間 小時")
        else:
            set_event_duration(group_id, value)
            reply(reply_token, f"✅ 活動時間已設定為 {value} 小時（從下次開團開始）")
        return True

    if text == "活動結束":
        reply(reply_token, "✅ 活動已結束" if end_event(group_id) else "目前沒有進行中的活動")
        return True

    if text.startswith("已繳"):
        targets = collect_targets(event, "已繳", text, user_id, user_name, group_id)
        if not targets:
            reply(reply_token, "❌ 請使用「已繳 @人」格式（可一次 @多人，自己用「我」）")
            return True
        for uid, _ in targets:
            mark_paid(uid, group_id)
        names = ", ".join(fmt_name(n) for _, n in targets)
        reply(reply_token, f"✅ 已清除 {names} 的帳目（目前 0 次）")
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
        removed = [name for uid, name in targets if remove_member(group_id, uid)]
        missing = [name for uid, name in targets if name not in removed]
        lines = []
        if removed:
            lines.append(f"✅ 已將 {', '.join(fmt_name(n) for n in removed)} 移出會員")
        if missing:
            lines.append(f"⚠️ {', '.join(fmt_name(n) for n in missing)} 不是會員")
        reply(reply_token, "\n".join(lines))
        return True

    if text in ("會員全部移除", "年繳全部移除"):
        reply(reply_token, request_confirmation(group_id, user_id, "會員全部移除"))
        return True

    if (text.startswith("管理員加入") or text.startswith("管理員移除")) and in_group:
        command = text[:5]
        targets = collect_targets(event, command, text, user_id, user_name, group_id)
        if not targets:
            reply(reply_token, f"❌ 請使用「{command} @人」格式（可一次 @多人）")
            return True
        done, skipped = [], []
        for uid, name in targets:
            if is_super_admin(uid):
                skipped.append(name)
            elif command == "管理員加入":
                add_group_admin(group_id, uid, name, user_id)
                done.append(name)
            elif remove_group_admin(group_id, uid):
                done.append(name)
            else:
                skipped.append(name)
        parts = []
        if done:
            action = "設為管理員" if command == "管理員加入" else "移除管理員"
            parts.append(f"✅ 已將 {', '.join(fmt_name(n) for n in done)} {action}")
        if skipped:
            why = "已是超級管理員" if command == "管理員加入" else "不是本群組管理員或無法移除"
            parts.append(f"⚠️ {', '.join(fmt_name(n) for n in skipped)}：{why}")
        reply(reply_token, "\n".join(parts))
        return True

    return False


@handler.add(JoinEvent)
def handle_join(event) -> None:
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
