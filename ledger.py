"""Reserve a local action key before dispatch. Never retry an uncertain outcome."""

import sqlite3
from contextlib import closing
from pathlib import Path


def reserve(db: Path, key: str, payload: bytes) -> str:
    if not key.strip():
        raise ValueError("empty action key")
    with closing(sqlite3.connect(db, timeout=5)) as conn, conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS actions "
            "(key TEXT PRIMARY KEY, payload BLOB NOT NULL)"
        )
        inserted = conn.execute(
            "INSERT INTO actions VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
            (key, payload),
        )
        if inserted.rowcount:
            return "dispatch"
        stored = conn.execute(
            "SELECT payload FROM actions WHERE key = ?", (key,)
        ).fetchone()
        if stored is None or stored[0] != payload:
            raise ValueError("key reused for a different action")
        return "reconcile"
