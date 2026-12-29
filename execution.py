"""Conservative dispatch for a single shared local SQLite ledger."""

import math
import sqlite3
import time
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Literal

from ledger import reserve

Outcome = Literal["COMPLETED", "FAILED", "UNCERTAIN", "RECONCILE"]
Provider = Callable[[str, bytes, float], bool]


def _record(db: Path, key: str, outcome: Outcome, evidence: str = "") -> Outcome:
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS receipts "
            "(key TEXT PRIMARY KEY, outcome TEXT NOT NULL, evidence TEXT NOT NULL)"
        )
        conn.execute(
            "INSERT INTO receipts VALUES (?, ?, ?) "
            "ON CONFLICT(key) DO UPDATE SET outcome=excluded.outcome, "
            "evidence=excluded.evidence WHERE receipts.outcome='UNCERTAIN'",
            (key, outcome, evidence),
        )
        if not conn.execute("SELECT changes()").fetchone()[0]:
            raise RuntimeError("receipt already finalized")
    return outcome


def status(db: Path, key: str) -> Outcome | None:
    """A missing receipt on a reserved key never grants permission to resend."""
    with closing(sqlite3.connect(db)) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master")}
        if (
            "actions" not in tables
            or not conn.execute("SELECT 1 FROM actions WHERE key=?", (key,)).fetchone()
        ):
            return None
        if "receipts" in tables:
            row = conn.execute(
                "SELECT outcome FROM receipts WHERE key=?", (key,)
            ).fetchone()
            if row and row[0] in ("COMPLETED", "FAILED", "UNCERTAIN"):
                result: Outcome = row[0]
                return result
        return "RECONCILE"


def resolve(db: Path, key: str, *, applied: bool, evidence: str) -> Outcome:
    """Operator only. Stop workers and verify the remote effect before use."""
    if type(applied) is not bool or not evidence.strip():
        raise ValueError("supply a verified outcome and evidence reference")
    if status(db, key) not in ("UNCERTAIN", "RECONCILE"):
        raise ValueError("no unresolved reservation")
    return _record(db, key, "COMPLETED" if applied else "FAILED", evidence)


def execute(
    db: Path,
    key: str,
    payload: bytes,
    send: Provider,
    *,
    timeout: float = 2.0,
    retry_window: float = 0.0,
    clock: Callable[[], float] = time.monotonic,
) -> Outcome:
    """Only opt into one retry when the endpoint guarantees key deduplication."""
    if (
        not math.isfinite(timeout)
        or timeout <= 0
        or not math.isfinite(retry_window)
        or retry_window < 0
    ):
        raise ValueError("invalid timing policy")
    if not isinstance(payload, bytes):
        raise TypeError("payload must be immutable bytes")
    if reserve(db, key, payload) != "dispatch":
        return "RECONCILE"
    start = clock()
    for attempt in range(2):
        try:
            confirmed = send(key, payload, timeout)
        except TimeoutError:
            if attempt == 0 and clock() - start + timeout < retry_window:
                continue
            break
        except Exception:
            _record(db, key, "UNCERTAIN")
            raise
        if confirmed is True:
            return _record(db, key, "COMPLETED")
        if confirmed is False and attempt == 0:
            return _record(db, key, "FAILED")
        break
    return _record(db, key, "UNCERTAIN")
