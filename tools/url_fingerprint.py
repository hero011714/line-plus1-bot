"""算出 DATABASE_URL 的指紋，跟 Render Logs 裡的「DB target:」比對。

用法（Windows）： py tools\\url_fingerprint.py
不會連線、不會顯示密碼，只顯示密碼長度與雜湊前 8 碼。
"""
import hashlib
from urllib.parse import unquote, urlparse

url = input("貼上 DATABASE_URL: ").strip().strip('"').strip("'").strip()
p = urlparse(url)
pw = unquote(p.password or "")
print(
    f"user={unquote(p.username or '')} host={p.hostname} port={p.port} "
    f"db={p.path.lstrip('/')} pw_len={len(pw)} pw_hash={hashlib.sha256(pw.encode()).hexdigest()[:8]}"
)
input("\n按 Enter 結束")
