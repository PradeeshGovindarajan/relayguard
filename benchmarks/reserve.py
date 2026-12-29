import platform
import sqlite3
import statistics
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from ledger import reserve

with TemporaryDirectory() as folder:
    db = Path(folder) / "bench.db"
    reserve(db, "warmup", b"example")
    print(platform.python_version(), platform.system(), sqlite3.sqlite_version)
    for expected in ("dispatch", "reconcile"):
        samples = []
        for i in range(1000):
            start = perf_counter_ns()
            outcome = reserve(db, str(i), b"example")
            samples.append((perf_counter_ns() - start) / 1e6)
            if outcome != expected:
                raise RuntimeError(outcome)
        print(
            expected,
            f"n=1000 p50 {statistics.median(samples):.3f} ms p95 {sorted(samples)[949]:.3f} ms",
        )
