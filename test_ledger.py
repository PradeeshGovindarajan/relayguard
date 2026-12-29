import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from ledger import reserve


class Reservations(TestCase):
    def setUp(self) -> None:
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = Path(folder.name) / "ledger.sqlite"

    def test_race(self) -> None:
        with ThreadPoolExecutor(8) as pool:
            results = list(pool.map(lambda _: reserve(self.db, "a", b"x"), range(64)))
        self.assertEqual(results.count("dispatch"), 1)
        self.assertEqual(results.count("reconcile"), 63)

    def test_conflicting_payload(self) -> None:
        reserve(self.db, "a", b"x")
        with self.assertRaises(ValueError):
            reserve(self.db, "a", b"y")

    def test_process_exit_before_dispatch(self) -> None:
        code = (
            "import os, sys; from ledger import reserve; from pathlib import Path; "
            "assert reserve(Path(sys.argv[1]), 'a', b'x') == 'dispatch'; os._exit(42)"
        )
        child = subprocess.run(
            [sys.executable, "-c", code, str(self.db)],
            cwd=Path(__file__).parent,
            timeout=10,
            check=False,
        )
        self.assertEqual(child.returncode, 42)
        self.assertEqual(reserve(self.db, "a", b"x"), "reconcile")
