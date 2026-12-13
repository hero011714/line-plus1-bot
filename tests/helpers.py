"""測試共用的小工具。"""
import main
from tests.conftest import GROUP


def balance(uid: str, group: str = GROUP) -> tuple[int, int]:
    """(累積次數, 應繳金額)"""
    return main.get_balance(uid, group)


def signup_count(uid: str, group: str = GROUP) -> int:
    with main.db_cursor() as cur:
        cur.execute("SELECT count FROM signups WHERE user_id=%s AND group_id=%s", (uid, group))
        row = cur.fetchone()
    return row[0] if row else 0


def waitlist(group: str = GROUP) -> list[str]:
    with main.db_cursor() as cur:
        cur.execute("SELECT user_id FROM waitlist WHERE group_id=%s ORDER BY seq", (group,))
        return [r[0] for r in cur.fetchall()]
