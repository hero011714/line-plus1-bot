"""LINE 羽球社團記帳機器人。

結構：
- 資料庫層：連線池、交易、啟動時的資料表建立與遷移
- 帳務邏輯：開團、報名、扣次數、單價、繳費（每個會改帳的動作都在單一交易內完成）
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
from contextlib import contextmanager
from dataclasses import dataclass

import psycopg2
from fastapi import FastAPI, Request
from linebot import LineBotApi, WebhookHandler
from linebot.exceptions import InvalidSignatureError
from linebot.models import JoinEvent, MessageEvent, TextMessage, TextSendMessage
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

line_bot_api = LineBotApi(CHANNEL_ACCESS_TOKEN)
handler = WebhookHandler(CHANNEL_SECRET)
app = FastAPI()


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


def _checkout(pool: pg_pool.ThreadedConnectionPool):
    """從連線池取一條可用的連線；閒置太久被伺服器關掉的連線會換一條新的。"""
    for _ in range(DB_MAX_CONNECTIONS + 1):
        try:
            conn = pool.getconn()
        except psycopg2.Error as e:
            _mark_db_failure(e)
            raise DatabaseUnavailable(str(e)) from e
        try:
            conn.autocommit = True
            with conn.cursor() as c:
                c.execute("SELECT 1")
            return conn
        except psycopg2.Error:
            pool.putconn(conn, close=True)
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
        except Exception:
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


# 查某群組設定值的 SQL 片段（群組設定 → 預設設定 → 程式預設）
def _config_int_sql(key: str, group_expr: str, fallback: int) -> str:
    return (
        f"COALESCE((SELECT value::int FROM config c WHERE c.group_id = {group_expr} "
        f"AND c.key = '{key}'), (SELECT value::int FROM config c WHERE "
        f"c.group_id = 'default' AND c.key = '{key}'), {fallback})"
    )


_schema_ready = False


def ensure_schema() -> None:
    """啟動時如果資料庫連不上，等第一次收到訊息時再建立資料表與遷移。"""
    if not _schema_ready and not init_tables():
        raise DatabaseUnavailable("資料表尚未初始化")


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
            # 舊版欄位調整
            cur.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS total_count INTEGER DEFAULT 0")
            cur.execute("ALTER TABLE signups ADD COLUMN IF NOT EXISTS count INTEGER DEFAULT 1")
            cur.execute("ALTER TABLE signups DROP COLUMN IF EXISTS expires_at")

            # 單價快照遷移：帳單改記「金額」，舊欠款用各群組目前的單價換算一次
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


def get_signup_limit(group_id: str) -> int:
    with db_cursor() as cur:
        return _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)


def get_max_per_action() -> int:
    with db_cursor() as cur:
        return _get_config_int(cur, "default", "max_per_action", DEFAULT_MAX_PER_ACTION)


def set_signup_limit(group_id: str, limit: int) -> None:
    with db_cursor() as cur:
        _set_config(cur, group_id, "signup_limit", limit)


def set_event_duration(group_id: str, hours: int) -> None:
    """只影響這個群組（舊版會改到所有群組）。"""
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
    with db_cursor() as cur:
        cur.execute(
            """
            INSERT INTO users (user_id, group_id, name, count, last_fetch)
            VALUES (%s, %s, %s, 0, %s)
            ON CONFLICT (user_id, group_id)
            DO UPDATE SET name = EXCLUDED.name, last_fetch = EXCLUDED.last_fetch
            """,
            (user_id, group_id, name, int(time.time())),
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
        return int(time.time()) - row[0] > interval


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
        if group_id and not group_id.startswith("private_"):
            profile = line_bot_api.get_group_member_profile(group_id, user_id)
        else:
            profile = line_bot_api.get_profile(user_id)
        if profile and profile.display_name:
            return profile.display_name
    except Exception as e:  # LINE API 失敗時改用資料庫裡的名稱
        log.warning("[NAME] %s -> %s", user_id[-4:], e)
    return None


def refresh_user_name(user_id: str, group_id: str, fallback: str = "") -> str:
    """需要時向 LINE 更新名稱，回傳目前可用的名稱。"""
    if should_fetch_profile(user_id, group_id):
        name = fetch_profile_name(user_id, group_id)
        if name:
            update_user_name(user_id, group_id, name)
            return name
    add_user(user_id, group_id, fallback)
    return get_user_name(user_id, group_id)


def resolve_display_name(user_id: str, group_id: str, stored: str | None) -> str:
    """名單、帳單用：沒有名稱時才向 LINE 查詢一次。"""
    if stored and stored != user_id[-4:]:
        return stored
    name = fetch_profile_name(user_id, group_id)
    if name:
        update_user_name(user_id, group_id, name)
        return name
    return stored or user_id[-4:]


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
            (group_id, user_id, name, added_by, int(time.time())),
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
# 年繳會員
# ══════════════════════════════════════════════════════════════════

def is_yearly_member(user_id: str, group_id: str) -> bool:
    with db_cursor() as cur:
        cur.execute(
            "SELECT 1 FROM yearly_members WHERE user_id=%s AND group_id=%s", (user_id, group_id)
        )
        return cur.fetchone() is not None


def add_yearly_member(user_id: str, group_id: str, name: str = "") -> None:
    with db_cursor() as cur:
        cur.execute(
            "INSERT INTO yearly_members (user_id, group_id, name) VALUES (%s, %s, %s) "
            "ON CONFLICT (user_id, group_id) DO UPDATE SET name = EXCLUDED.name",
            (user_id, group_id, name),
        )


def remove_yearly_member(user_id: str, group_id: str) -> None:
    with db_cursor() as cur:
        cur.execute(
            "DELETE FROM yearly_members WHERE user_id=%s AND group_id=%s", (user_id, group_id)
        )


def get_yearly_members(group_id: str) -> list[tuple[str, str]]:
    with db_cursor() as cur:
        cur.execute("SELECT user_id, name FROM yearly_members WHERE group_id=%s", (group_id,))
        return cur.fetchall()


def remove_all_yearly_members(group_id: str) -> int:
    with db_cursor() as cur:
        cur.execute("DELETE FROM yearly_members WHERE group_id=%s", (group_id,))
        return cur.rowcount


# ══════════════════════════════════════════════════════════════════
# 帳務：開團、報名、扣次數
# ══════════════════════════════════════════════════════════════════

@dataclass
class SignupResult:
    status: str  # ok / no_event / full / not_signed_up / insufficient / active
    total: int = 0
    limit: int = 0
    first_signup: bool = False
    user_count: int = 0
    remaining_hours: int = 0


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
    cur.execute("SELECT COALESCE(SUM(count), 0) FROM signups WHERE group_id=%s", (group_id,))
    return int(cur.fetchone()[0])


def _charge(cur, user_id: str, group_id: str, name: str, n: int, price: int) -> None:
    """記帳：次數 +n、金額 +n×本場單價（n 可為負數，最低扣到 0）。"""
    cur.execute(
        """
        INSERT INTO users (user_id, group_id, name, count, amount, last_fetch)
        VALUES (%s, %s, %s, GREATEST(%s, 0), GREATEST(%s, 0), 0)
        ON CONFLICT (user_id, group_id) DO UPDATE SET
            count = GREATEST(users.count + %s, 0),
            amount = GREATEST(users.amount + %s, 0),
            name = COALESCE(NULLIF(EXCLUDED.name, ''), users.name)
        """,
        (user_id, group_id, name, n, n * price, n, n * price),
    )


def open_event(group_id: str, user_id: str, name: str) -> SignupResult:
    """開團：開團者自動報名 1 人。本場單價在開團時記下。"""
    now = int(time.time())
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        active = _active_event(cur, group_id, now)
        if active:
            return SignupResult("active", remaining_hours=(active[0] - now) // 3600)
        price = _get_config_int(cur, group_id, "price", DEFAULT_PRICE)
        hours = _get_config_int(cur, group_id, "event_duration", DEFAULT_EVENT_HOURS)
        cur.execute("DELETE FROM signups WHERE group_id=%s", (group_id,))
        cur.execute("DELETE FROM events WHERE group_id=%s", (group_id,))
        cur.execute(
            "INSERT INTO events (group_id, started_at, expires_at, total_count, price) "
            "VALUES (%s, %s, %s, 1, %s)",
            (group_id, now, now + hours * 3600, price),
        )
        cur.execute(
            "INSERT INTO signups (user_id, group_id, name, count, signup_time) "
            "VALUES (%s, %s, %s, 1, %s)",
            (user_id, group_id, name, now),
        )
        _charge(cur, user_id, group_id, name, 1, price)
        return SignupResult("ok", total=1, first_signup=True, user_count=1)


def add_signup(group_id: str, user_id: str, name: str, n: int) -> SignupResult:
    """報名 +n。檢查上限與寫入在同一個交易、同一把群組鎖裡，不會超額。"""
    now = int(time.time())
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        active = _active_event(cur, group_id, now)
        if not active:
            return SignupResult("no_event")
        price = active[1]
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        total = _event_total(cur, group_id)
        if total + n > limit:
            return SignupResult("full", total=total, limit=limit)
        cur.execute(
            "SELECT count FROM signups WHERE user_id=%s AND group_id=%s", (user_id, group_id)
        )
        row = cur.fetchone()
        if row is None:
            cur.execute(
                "INSERT INTO signups (user_id, group_id, name, count, signup_time) "
                "VALUES (%s, %s, %s, %s, %s)",
                (user_id, group_id, name, n, now),
            )
            user_count = n
        else:
            cur.execute(
                "UPDATE signups SET count = count + %s WHERE user_id=%s AND group_id=%s",
                (n, user_id, group_id),
            )
            user_count = row[0] + n
        cur.execute(
            "UPDATE events SET total_count = total_count + %s WHERE group_id=%s", (n, group_id)
        )
        _charge(cur, user_id, group_id, name, n, price)
        return SignupResult(
            "ok", total=total + n, limit=limit, first_signup=row is None, user_count=user_count
        )


def remove_signup(group_id: str, user_id: str, n: int) -> SignupResult:
    """扣次數 -n。扣到 0 就從本次名單移除。退回的金額用本場單價計算。"""
    now = int(time.time())
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        active = _active_event(cur, group_id, now)
        if not active:
            return SignupResult("no_event")
        price = active[1]
        cur.execute(
            "SELECT count FROM signups WHERE user_id=%s AND group_id=%s", (user_id, group_id)
        )
        row = cur.fetchone()
        if row is None:
            return SignupResult("not_signed_up")
        current = row[0] or 0
        if n > current:
            return SignupResult("insufficient", user_count=current)
        if current - n == 0:
            cur.execute(
                "DELETE FROM signups WHERE user_id=%s AND group_id=%s", (user_id, group_id)
            )
        else:
            cur.execute(
                "UPDATE signups SET count = count - %s WHERE user_id=%s AND group_id=%s",
                (n, user_id, group_id),
            )
        cur.execute(
            "UPDATE events SET total_count = GREATEST(total_count - %s, 0) WHERE group_id=%s",
            (n, group_id),
        )
        _charge(cur, user_id, group_id, "", -n, price)
        return SignupResult("ok", total=_event_total(cur, group_id), user_count=current - n)


def set_price(group_id: str, new_price: int) -> int:
    """設定單價。進行中的活動一併改成新單價（已報名的人次重新計價），
    之前場次的欠款不受影響。回傳本場被重新計價的人次。"""
    now = int(time.time())
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        _set_config(cur, group_id, "price", new_price)
        active = _active_event(cur, group_id, now)
        if not active or active[1] == new_price:
            if active:
                cur.execute("UPDATE events SET price=%s WHERE group_id=%s", (new_price, group_id))
            return 0
        diff = new_price - active[1]
        cur.execute(
            """
            UPDATE users u SET amount = GREATEST(u.amount + s.count * %s, 0)
            FROM signups s
            WHERE s.group_id = %s AND u.group_id = s.group_id AND u.user_id = s.user_id
            """,
            (diff, group_id),
        )
        cur.execute("UPDATE events SET price=%s WHERE group_id=%s", (new_price, group_id))
        return _event_total(cur, group_id)


def is_event_active(group_id: str) -> bool:
    with db_cursor() as cur:
        return _active_event(cur, group_id, int(time.time())) is not None


def get_event_remaining_hours(group_id: str) -> int:
    now = int(time.time())
    with db_cursor() as cur:
        active = _active_event(cur, group_id, now)
    return (active[0] - now) // 3600 if active else 0


def end_event(group_id: str) -> bool:
    """提早結束活動。帳目保留，只清掉本次名單。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        if not _active_event(cur, group_id, int(time.time())):
            return False
        cur.execute("DELETE FROM signups WHERE group_id=%s", (group_id,))
        cur.execute("DELETE FROM events WHERE group_id=%s", (group_id,))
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
    """重置全部：清空帳目、活動與設定。管理員與年繳名單保留。"""
    with db_cursor(transaction=True) as cur:
        _lock_group(cur, group_id)
        cur.execute("UPDATE users SET count=0, amount=0 WHERE group_id=%s", (group_id,))
        cur.execute("DELETE FROM signups WHERE group_id=%s", (group_id,))
        cur.execute("DELETE FROM events WHERE group_id=%s", (group_id,))
        cur.execute("DELETE FROM config WHERE group_id=%s", (group_id,))


def clear_group_data(group_id: str) -> None:
    """退出群組前清除這個群組的所有資料。"""
    with db_cursor(transaction=True) as cur:
        for table in ("users", "signups", "events", "config", "yearly_members", "group_admins"):
            cur.execute(f"DELETE FROM {table} WHERE group_id=%s", (group_id,))


# ══════════════════════════════════════════════════════════════════
# 訊息組裝
# ══════════════════════════════════════════════════════════════════

def build_list_message(group_id: str) -> str:
    with db_cursor() as cur:
        cur.execute(
            """
            SELECT s.user_id, COALESCE(NULLIF(u.name, ''), s.name), s.count,
                   y.user_id IS NOT NULL
            FROM signups s
            LEFT JOIN users u ON u.user_id = s.user_id AND u.group_id = s.group_id
            LEFT JOIN yearly_members y ON y.user_id = s.user_id AND y.group_id = s.group_id
            WHERE s.group_id = %s
            ORDER BY s.count DESC, s.signup_time
            """,
            (group_id,),
        )
        rows = cur.fetchall()
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
    if not rows:
        return "📋 目前無人報名"
    lines = ["🏸 打球名單：", ""]
    for idx, (uid, name, count, yearly) in enumerate(rows, 1):
        name = resolve_display_name(uid, group_id, name)
        tag = " [年繳]" if yearly else ""
        lines.append(f"{idx}. {fmt_name(name)} ({count}人){tag}")
    lines.append("----------------------")
    lines.append(f"👥 報名：{sum(r[2] for r in rows)} 人 / 上限：{limit} 人")
    return "\n".join(lines)


def _bill_lines(rows, group_id: str) -> list[str]:
    lines = []
    for uid, name, count, amount in rows:
        name = resolve_display_name(uid, group_id, name)
        lines.append(f"  {fmt_name(name)}: {count}次 / {amount}元")
    return lines


_BILL_SQL = """
    SELECT u.user_id, u.name, u.count, u.amount, u.group_id
    FROM users u
    LEFT JOIN yearly_members y ON y.user_id = u.user_id AND y.group_id = u.group_id
    WHERE y.user_id IS NULL AND (u.amount > 0 OR u.count > 0) {where}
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


def build_status_message(group_id: str) -> str:
    with db_cursor() as cur:
        cur.execute("SELECT pg_database_size(current_database())")
        size_mb = cur.fetchone()[0] / (1024 * 1024)
        cur.execute("SELECT COUNT(*) FROM users WHERE group_id=%s", (group_id,))
        user_count = cur.fetchone()[0]
        price = _get_config_int(cur, group_id, "price", DEFAULT_PRICE)
        limit = _get_config_int(cur, group_id, "signup_limit", DEFAULT_SIGNUP_LIMIT)
        hours = _get_config_int(cur, group_id, "event_duration", DEFAULT_EVENT_HOURS)
        total = _event_total(cur, group_id)
    remaining = get_event_remaining_hours(group_id)
    active = is_event_active(group_id)
    msg = (
        "📊 系統狀態：\n\n"
        f"💾 資料庫使用：{size_mb:.1f} MB\n\n"
        "👥 目前群組：\n"
        f"   活動：{'已開啟（剩餘 ' + str(remaining) + ' 小時）' if active else '未開啟'}\n"
        f"   報名人數：{total if active else 0} / {limit} 人\n"
        f"   登記用戶：{user_count} 人\n"
        f"   目前單價：{price} 元\n"
        f"   活動時間：{hours} 小時"
    )
    if size_mb > 450:
        msg += "\n\n⚠️ 警告：資料庫使用量接近免費方案上限（500 MB）！"
    return msg


def build_help_message(user_id: str, group_id: str) -> str:
    lines = [
        "📋 記帳機器人指令：",
        "",
        "【指令】",
        "今天打球+1 / 明天打球+1：開團",
        "+ / +N：報名（最多 10 次）",
        "- / -N：扣次數",
        "查帳：查看自己的帳目",
        "群組帳單：查看當前群組所有欠款",
        "名單：查看本次報名名單",
        "管理員名單：查看本群組管理員",
    ]
    if is_group_admin(user_id, group_id):
        lines += [
            "",
            "【管理員指令】",
            "設定單價 [數字]（進行中的活動一併調整，之前場次不受影響）",
            "設定報名人數上限 [數字]",
            "設定活動時間 [小時]",
            "@人 +N / -N：替他人記錄",
            "已繳 @人：清除帳目（可一次 @多人，自己用「我」）",
            "年繳加入 / 年繳移除 @人：管理年繳會員（自己用「我」）",
            "年繳名單：查看年繳會員",
            "年繳全部移除：移除所有年繳會員",
            "管理員加入 / 管理員移除 @人：管理本群組管理員",
            "活動結束：提早結束活動",
        ]
    if is_super_admin(user_id):
        lines += [
            "",
            "【超級管理員指令】",
            "重置全部：清除本群組所有紀錄資料",
            "全部帳單：查看所有群組的欠款",
            "退出群組：清除資料並退出",
            "狀態：查看系統狀態",
        ]
    return "\n".join(lines)


# ══════════════════════════════════════════════════════════════════
# LINE 事件處理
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


def reply(reply_token: str, text: str) -> None:
    line_bot_api.reply_message(reply_token, TextSendMessage(text=text))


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
    """移除訊息裡的 @提及，只留下指令文字。"""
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


def _signup_reply(result: SignupResult, target_name: str | None = None) -> str:
    if result.first_signup:
        who = f"（{fmt_name(target_name)}）" if target_name else ""
        return f"報名成功{who}，累計人數 {result.total} 人"
    return f"✅ 累計人數 {result.total} 人"


def _minus_reply(result: SignupResult, target_name: str | None = None) -> str:
    if result.user_count == 0:
        who = f"（{fmt_name(target_name)}）" if target_name else ""
        return f"本次不報名{who}，累計人數 {result.total} 人"
    return f"✅ 累計人數 {result.total} 人"


def handle_admin_mention_delta(event, user_id: str, group_id: str, reply_token: str) -> bool:
    """管理員「@人 +N / @人 -N」。有處理就回傳 True。"""
    targets = _mentionees(event)
    if not targets:
        return False
    target = targets[0]
    rest = event.message.text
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
        fallback = event.message.text[target.index:target.index + target.length].lstrip("@").strip()
    target_name = refresh_user_name(target.user_id, group_id, fallback)

    if sign == "+":
        result = add_signup(group_id, target.user_id, target_name, n)
        if result.status == "no_event":
            reply(reply_token, "活動尚未開始")
        elif result.status == "full":
            reply(reply_token, f"⚠️ 人數已滿（{result.total}/{result.limit}），無法報名")
        else:
            reply(reply_token, _signup_reply(result, target_name))
    else:
        result = remove_signup(group_id, target.user_id, n)
        if result.status == "no_event":
            reply(reply_token, "⚠️ 活動尚未開始或已結束")
        elif result.status == "not_signed_up":
            reply(reply_token, f"{fmt_name(target_name)} 尚未報到")
        elif result.status == "insufficient":
            reply(reply_token, f"⚠️ 次數不足，{fmt_name(target_name)} 目前最多可扣 {result.user_count} 次")
        else:
            reply(reply_token, _minus_reply(result, target_name))
    return True


def _parse_int_arg(text: str) -> int | None:
    try:
        return int(text.split()[-1])
    except (ValueError, IndexError):
        return None


@handler.add(MessageEvent, message=TextMessage)
def handle_message(event) -> None:
    reply_token = event.reply_token
    try:
        ensure_schema()
        _handle_message(event)
    except DatabaseUnavailable as e:
        log.error("DB unavailable while handling message: %s", e)
        try:
            reply(reply_token, "❌ 資料庫暫時無法連線，請稍後再試")
        except Exception:
            pass


def _handle_message(event) -> None:
    user_id = event.source.user_id
    group_id = get_group_id(event)
    reply_token = event.reply_token
    source_type = event.source.type
    in_group = source_type in ("group", "room")

    is_admin = is_group_admin(user_id, group_id)
    is_super = is_super_admin(user_id)

    # 管理員 @人 +N / -N（要在移除 @ 之前判斷）
    if is_admin and in_group and handle_admin_mention_delta(event, user_id, group_id, reply_token):
        return

    text = strip_mentions(event, event.message.text.strip())
    user_name = refresh_user_name(user_id, group_id)

    # ── 所有人 ─────────────────────────────────────────────────
    if text in ("幫助", "help"):
        reply(reply_token, build_help_message(user_id, group_id))
        return

    if text == "查帳":
        count, amount = get_balance(user_id, group_id)
        if is_yearly_member(user_id, group_id):
            reply(reply_token, f"@{user_name} 目前 {count} 次，應繳 0 元（年繳會員）")
        else:
            reply(reply_token, f"@{user_name} 目前 {count} 次，應繳 {amount} 元")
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
        if text == "重置全部":
            reset_group(group_id)
            reply(reply_token, "✅ 已清除本群組所有紀錄資料（管理員與年繳名單保留）")
            return
        if text == "退出群組" and in_group:
            clear_group_data(group_id)
            reply(reply_token, "👋 已清除所有資料，即將退出群組...")
            if source_type == "group":
                line_bot_api.leave_group(group_id)
            else:
                line_bot_api.leave_room(group_id)
            return

    # ── 群組管理員 ───────────────────────────────────────────────
    if is_admin:
        if text.startswith("設定單價"):
            value = _parse_int_arg(text)
            if value is None or value < 0:
                reply(reply_token, "❌ 格式錯誤，請輸入：設定單價 數字")
                return
            repriced = set_price(group_id, value)
            extra = f"\n（本次活動已報名的 {repriced} 人次一併調整，之前場次不受影響）" if repriced else ""
            reply(reply_token, f"✅ 單價已設定為 {value} 元{extra}")
            return

        if text.startswith("設定報名人數上限"):
            value = _parse_int_arg(text)
            if value is None or value <= 0:
                reply(reply_token, "❌ 格式錯誤，請輸入：設定報名人數上限 數字")
                return
            set_signup_limit(group_id, value)
            reply(reply_token, f"✅ 報名人數上限已設定為 {value} 人")
            return

        if text.startswith("設定活動時間"):
            value = _parse_int_arg(text)
            if value is None or value <= 0:
                reply(reply_token, "❌ 格式錯誤，請輸入：設定活動時間 小時")
                return
            set_event_duration(group_id, value)
            reply(reply_token, f"✅ 活動時間已設定為 {value} 小時（從下次開團開始）")
            return

        if text == "活動結束":
            reply(reply_token, "✅ 活動已結束" if end_event(group_id) else "目前沒有進行中的活動")
            return

        if text.startswith("已繳"):
            targets = collect_targets(event, "已繳", text, user_id, user_name, group_id)
            if not targets:
                reply(reply_token, "❌ 請使用「已繳 @人」格式（可一次 @多人，自己用「我」）")
                return
            for uid, _ in targets:
                mark_paid(uid, group_id)
            names = ", ".join(fmt_name(n) for _, n in targets)
            reply(reply_token, f"✅ 已清除 {names} 的帳目（目前 0 次）")
            return

        if text.startswith("年繳加入") or text.startswith("年繳移除"):
            command = text[:4]
            targets = collect_targets(event, command, text, user_id, user_name, group_id)
            if not targets:
                reply(reply_token, f"❌ 請使用「{command} @人」格式（可一次 @多人，自己用「我」）")
                return
            for uid, name in targets:
                if command == "年繳加入":
                    add_yearly_member(uid, group_id, name)
                else:
                    remove_yearly_member(uid, group_id)
            names = ", ".join(fmt_name(n) for _, n in targets)
            action = "設為年繳會員" if command == "年繳加入" else "移出年繳會員"
            reply(reply_token, f"✅ 已將 {names} {action}")
            return

        if text == "年繳名單":
            rows = get_yearly_members(group_id)
            if not rows:
                reply(reply_token, "📋 目前沒有年繳會員")
            else:
                lines = ["📋 年繳會員名單："]
                lines += [f"  {fmt_name(name or uid[-4:])}" for uid, name in rows]
                reply(reply_token, "\n".join(lines))
            return

        if text == "年繳全部移除":
            count = remove_all_yearly_members(group_id)
            reply(reply_token, f"✅ 已移除全部 {count} 位年繳會員" if count else "📋 目前沒有年繳會員")
            return

        if (text.startswith("管理員加入") or text.startswith("管理員移除")) and in_group:
            command = text[:5]
            targets = collect_targets(event, command, text, user_id, user_name, group_id)
            if not targets:
                reply(reply_token, f"❌ 請使用「{command} @人」格式（可一次 @多人）")
                return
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
            return

    # ── 開團、報名、扣次數 ───────────────────────────────────────
    if text in ("今天打球+1", "今天打球+", "明天打球+1", "明天打球+"):
        result = open_event(group_id, user_id, user_name)
        if result.status == "active":
            reply(reply_token, f"⚠️ 活動進行中，請等待結束後再開團（剩餘 {result.remaining_hours} 小時）")
        else:
            reply(reply_token, f"報名成功，累計人數 {result.total} 人")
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
        if result.status == "no_event":
            reply(reply_token, "活動尚未開始")
        elif result.status == "full":
            reply(reply_token, f"⚠️ 人數已滿（{result.total}/{result.limit}），無法報名")
        else:
            reply(reply_token, _signup_reply(result))
        return

    if text.startswith("-"):
        n = parse_delta(text, "-")
        if n <= 0:
            reply(reply_token, "❌ 請輸入有效整數（如 -、-5）")
            return
        result = remove_signup(group_id, user_id, n)
        if result.status == "no_event":
            reply(reply_token, "⚠️ 活動尚未開始或已結束")
        elif result.status == "not_signed_up":
            reply(reply_token, "請先「+1」報到")
        elif result.status == "insufficient":
            reply(reply_token, f"⚠️ 次數不足，目前最多可扣 {result.user_count} 次")
        else:
            reply(reply_token, _minus_reply(result))
        return


@handler.add(JoinEvent)
def handle_join(event) -> None:
    reply(
        event.reply_token,
        "大家好！我是記帳機器人，專門用來管理球場活動報名和記帳。\n\n"
        "有任何問題請輸入「幫助」查看完整指令列表！",
    )


# ══════════════════════════════════════════════════════════════════
# HTTP 路由
# ══════════════════════════════════════════════════════════════════

@app.get("/")
@app.head("/")
async def health_check() -> str:
    # 給 cron-job.org 定時 ping，讓 Render 免費方案不休眠
    return "OK"


@app.get("/me")
async def bot_me() -> dict:
    return {"bot_user_id": await run_in_threadpool(get_bot_user_id)}


@app.head("/callback")
async def callback_head() -> str:
    return "OK"


@app.post("/callback")
async def callback(request: Request) -> str:
    body = (await request.body()).decode()
    signature = request.headers.get("X-Line-Signature", "")
    try:
        # 在背景執行緒處理，等 LINE API 或資料庫時不會擋住其他訊息
        await run_in_threadpool(handler.handle, body, signature)
    except InvalidSignatureError:
        return "Invalid signature"
    except Exception:
        log.exception("Webhook error")
        return "Error"
    return "OK"


@app.on_event("startup")
async def on_startup() -> None:
    await run_in_threadpool(init_tables)
    await run_in_threadpool(get_bot_user_id)
