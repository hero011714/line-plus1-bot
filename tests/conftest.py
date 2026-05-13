"""
Test configuration and helpers for the line_bot test suite.

Handles mocking psycopg2 (requires C extensions not available in the
test environment) and sets environment variables before main.py is imported.
"""
import sys
import os
from unittest.mock import MagicMock

if "psycopg2" not in sys.modules:
    sys.modules["psycopg2"] = MagicMock()

os.environ.setdefault("CHANNEL_SECRET", "test_secret")
os.environ.setdefault("CHANNEL_ACCESS_TOKEN", "test_token")
os.environ.setdefault("ADMIN_ID", "admin_user_id")
os.environ.setdefault("DATABASE_URL", "postgresql://localhost/test")

project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if project_root not in sys.path:
    sys.path.insert(0, project_root)


class FakeCursor:
    """A fake database cursor that returns pre-configured results
    based on SQL query fragment matching."""

    def __init__(self):
        self._fetchall_results = {}
        self._fetchone_results = {}
        self._last_query = ""
        self._last_params = None
        self.execute_calls = []

    def add_fetchall(self, query_fragment: str, rows: list):
        self._fetchall_results[query_fragment] = rows

    def add_fetchone(self, query_fragment: str, row):
        self._fetchone_results[query_fragment] = row

    def execute(self, query, params=None):
        self._last_query = query.strip()
        self._last_params = params
        self.execute_calls.append((self._last_query, params))

    def fetchall(self):
        for fragment, rows in self._fetchall_results.items():
            if fragment in self._last_query:
                return list(rows)
        return []

    def fetchone(self):
        for fragment, row in self._fetchone_results.items():
            if fragment in self._last_query:
                return row
        return None

    def close(self):
        pass


def make_event(text, user_id="test_user", source_type="group",
               group_id="test_group"):
    """Create a fake LINE MessageEvent for testing."""
    event = MagicMock()
    event.source.user_id = user_id
    event.source.type = source_type
    if source_type == "group":
        event.source.group_id = group_id
    elif source_type == "room":
        event.source.room_id = group_id
    else:
        event.source.group_id = None
    event.message.text = text
    event.message.mention = None
    event.reply_token = "test_reply_token"
    return event