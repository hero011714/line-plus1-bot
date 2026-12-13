"""備份資料庫：把所有資料表匯出成一個 JSON 檔（存在執行指令的資料夾）。

用法（Windows）：
    py tools\\backup_db.py
執行後貼上 DATABASE_URL（跟 Render 上的一樣），會產生 backup_年月日_時分秒.json。
需要 psycopg 或 psycopg2：py -m pip install "psycopg[binary]"
"""
import json
from datetime import datetime

try:
    import psycopg as pg
except ImportError:
    import psycopg2 as pg

TABLES = ["users", "signups", "events", "config", "yearly_members", "group_admins"]

url = input("貼上 DATABASE_URL: ").strip().strip('"')
conn = pg.connect(url)
cur = conn.cursor()
cur.execute(
    "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()"
)
existing = {row[0] for row in cur.fetchall()}

backup = {"created_at": datetime.now().isoformat(), "tables": {}}
for table in TABLES:
    if table not in existing:
        continue
    cur.execute(f"SELECT * FROM {table}")
    columns = [d[0] for d in cur.description]
    rows = [dict(zip(columns, row)) for row in cur.fetchall()]
    backup["tables"][table] = rows
    print(f"  {table}: {len(rows)} 筆")
conn.close()

filename = f"backup_{datetime.now():%Y%m%d_%H%M%S}.json"
with open(filename, "w", encoding="utf-8") as f:
    json.dump(backup, f, ensure_ascii=False, indent=2, default=str)
print(f"✅ 已備份到 {filename}")
input("\n按 Enter 結束")
