import http.client
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from execution import execute, resolve, status


class ExecutionTests(TestCase):
    def setUp(self) -> None:
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = Path(folder.name) / "ledger.sqlite"

    def test_single_dispatch(self) -> None:
        sent = []

        def send(k: str, p: bytes, t: float) -> bool:
            sent.append(k)
            return True

        with ThreadPoolExecutor(8) as workers:
            outcomes = list(
                workers.map(lambda _: execute(self.db, "k", b"x", send), range(64))
            )
        self.assertEqual(sent, ["k"])
        self.assertEqual(outcomes.count("RECONCILE"), 63)
        self.assertEqual(status(self.db, "k"), "COMPLETED")

    def test_rejection(self) -> None:
        self.assertEqual(execute(self.db, "a", b"x", lambda *_: False), "FAILED")
        with self.assertRaises(ValueError):
            resolve(self.db, "a", applied=True, evidence="late")

    def test_timeout_without_deduplication(self) -> None:
        calls: list[str] = []

        def timeout(k: str, p: bytes, t: float, calls: list[str] = calls) -> bool:
            calls.append(k)
            raise TimeoutError

        self.assertEqual(execute(self.db, "a", b"x", timeout), "UNCERTAIN")
        self.assertEqual(execute(self.db, "a", b"x", timeout), "RECONCILE")
        self.assertEqual(calls, ["a"])
        with self.assertRaises(ValueError):
            resolve(self.db, "a", applied=True, evidence="")
        resolve(self.db, "a", applied=True, evidence="provider receipt 7")
        self.assertEqual(status(self.db, "a"), "COMPLETED")

    def test_window_and_attempt_limit(self) -> None:
        for window, expected in [(3, 1), (3.1, 2)]:
            calls: list[str] = []
            times = iter([0.0, 1.0])

            def timeout(k: str, p: bytes, t: float, calls: list[str] = calls) -> bool:
                calls.append(k)
                raise TimeoutError

            result = execute(
                self.db,
                str(window),
                b"x",
                timeout,
                retry_window=window,
                clock=times.__next__,
            )
            self.assertEqual(result, "UNCERTAIN")
            self.assertEqual(len(calls), expected)

    def test_second_rejection_cannot_disprove_first_effect(self) -> None:
        seen = []

        def send(k: str, p: bytes, t: float) -> bool:
            seen.append(k)
            if len(seen) == 1:
                raise TimeoutError
            return False

        self.assertEqual(
            execute(self.db, "a", b"x", send, retry_window=30), "UNCERTAIN"
        )

    def test_invalid_timeout(self) -> None:
        for value in [0.0, -1.0, float("nan"), float("inf")]:
            with self.assertRaises(ValueError):
                execute(self.db, "a", b"x", lambda *_: True, timeout=value)
        self.assertIsNone(status(self.db, "a"))

    def test_unexpected_transport_error(self) -> None:
        def send(k: str, p: bytes, t: float) -> bool:
            raise ConnectionError

        with self.assertRaises(ConnectionError):
            execute(self.db, "a", b"x", send)
        self.assertEqual(status(self.db, "a"), "UNCERTAIN")

    def test_crash_after_effect_before_receipt(self) -> None:
        effect = self.db.with_suffix(".log")
        script = """import os,sys
from execution import execute
from pathlib import Path
def send(*args):
    Path(sys.argv[2]).write_text("applied")
    os._exit(42)
execute(Path(sys.argv[1]),"a",b"x",send)
"""
        child = subprocess.run(
            [sys.executable, "-c", script, str(self.db), str(effect)],
            cwd=Path(__file__).parent,
            timeout=10,
            check=False,
        )
        self.assertEqual(child.returncode, 42)
        self.assertEqual(effect.read_text(), "applied")
        self.assertEqual(status(self.db, "a"), "RECONCILE")
        self.assertEqual(
            execute(self.db, "a", b"x", lambda *_: self.fail("duplicate")), "RECONCILE"
        )

    def test_lost_http_reply(self) -> None:
        calls: list[tuple[str, bytes]] = []
        effects: dict[str, bytes] = {}

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                key = self.headers["Idempotency-Key"]
                data = self.rfile.read(int(self.headers["Content-Length"]))
                calls.append((key, data))
                if key not in effects:
                    effects[key] = data
                    self.close_connection = True
                    return
                self.send_response_only(204)
                self.end_headers()

        with HTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, args=(0.01,))
            thread.start()

            def send(k: str, p: bytes, t: float) -> bool:
                conn = http.client.HTTPConnection(
                    "127.0.0.1", server.server_port, timeout=t
                )
                try:
                    conn.request("POST", "/", body=p, headers={"Idempotency-Key": k})
                    if conn.getresponse().status != 204:
                        raise ConnectionError
                    return True
                except http.client.RemoteDisconnected as err:
                    raise TimeoutError from err
                finally:
                    conn.close()

            try:
                self.assertEqual(
                    execute(self.db, "a", b"x", send, retry_window=10), "COMPLETED"
                )
            finally:
                server.shutdown()
                thread.join()
        self.assertEqual(calls, [("a", b"x")] * 2)
        self.assertEqual(effects, {"a": b"x"})
