import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from socket import socket
from threading import Thread
from urllib.request import urlopen
from unittest.mock import patch

from fbs_sync.feed import FeedError, Snapshot, Superseded
from tests.mock_wb import MockWB, card

ROOT = Path(__file__).resolve().parents[1]


class ServiceTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.file = self.root / "stocks.csv"
        self.file.write_bytes((ROOT / "examples/sample.csv").read_bytes())
        self.mock = MockWB()
        self.addCleanup(self.mock.server_close)
        Thread(target=self.mock.serve_forever, daemon=True).start()
        self.addCleanup(self.mock.shutdown)
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("WB_")}
        self.env.update({
            "WB_API_TOKEN": "synthetic-test-secret",
            "WB_CONTENT_API_URL": self.mock.url,
            "WB_MARKETPLACE_API_URL": self.mock.url,
            "WB_COMMON_API_URL": self.mock.url,
            "WB_CSV_PATH": str(self.file),
            "WB_STATE_DIR": str(self.root / "state"),
            "WB_MARKET_INTERVAL": "0.2",
            "WB_SETTLE_SECONDS": "0.05",
            "PYTHONUTF8": "1",
        })

    def run_pass(self, *args, code=0):
        result = subprocess.run([sys.executable, "-m", "fbs_sync", "--once", *args],
                                cwd=ROOT, env=self.env, capture_output=True, encoding="utf-8", timeout=35)
        self.assertEqual(result.returncode, code, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def writes(self):
        return [data["stocks"] for method, _, data in self.mock.requests if method == "PUT"]

    def publish(self, rows):
        temporary = self.file.with_suffix(".tmp")
        temporary.write_text("баркод;остаток\n" + rows, encoding="utf-8")
        temporary.replace(self.file)

    def start_periodic(self, interval="1"):
        with socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        self.env.update(WB_POLL_SECONDS=interval, WB_STATUS_PORT=str(port))
        process = subprocess.Popen([sys.executable, "-m", "fbs_sync"], cwd=ROOT,
                                   env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        def stop():
            process.terminate()
            process.wait(5)

        self.addCleanup(stop)
        return f"http://127.0.0.1:{port}"

    def wait_for(self, url, predicate, timeout=15):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with urlopen(url + "/api/status", timeout=1) as response:
                    state = json.load(response)
                if predicate(state):
                    return state
            except OSError:
                pass
            time.sleep(0.08)
        self.fail("Ожидаемое состояние не появилось.")

    def test_one_pass_and_idempotent_reconciliation(self):
        report = self.run_pass()
        self.assertEqual((report["updated"], report["unchanged"]), (2, 1))
        self.assertEqual(self.mock.inventory, {101: 7, 102: 0, 103: 18, 104: 33})
        self.assertEqual(self.writes(), [[{"chrtId": 101, "amount": 7}, {"chrtId": 102, "amount": 0}]])
        report = self.run_pass()
        self.assertEqual((report["updated"], report["unchanged"]), (0, 3))
        self.assertEqual(len(self.writes()), 1)
        log = (self.root / "state/wb.log").read_text(encoding="utf-8")
        self.assertNotIn(self.env["WB_API_TOKEN"], log)
        self.assertIn('"Authorization": "[MASKED]"', log)

    def test_paginated_catalog_and_ambiguous_size(self):
        self.mock.cards = [card(500 + i, str(900000 + i)) for i in range(100)] + self.mock.cards
        self.mock.cards += [card(105, "0000000000002"), card(106, "900", "901")]
        self.publish("0000000000001;7\n0000000000002;8\n900;1\n901;2\n345;1\n")
        report = self.run_pass(code=1)
        self.assertEqual(report["updated"], 1)
        self.assertEqual({issue["code"] for issue in report["issues"]},
                         {"ambiguous_barcode", "unknown_barcode", "size_conflict"})
        pages = [data for _, path, data in self.mock.requests if path == "/content/v2/get/cards/list"]
        self.assertEqual(pages[1]["settings"]["cursor"]["nmID"], 100599)
        self.assertEqual(self.mock.inventory[102], 9)

    def test_invalid_values_and_duplicate_conflict_leave_positions_untouched(self):
        self.publish("0000000000001;7\n0000000000001;7\n0000000000002;0\n"
                     "0000000000002;8\n0000000000003;н/д\n0000000000003;7\n")
        report = self.run_pass(code=1)
        self.assertEqual(report["updated"], 1)
        self.assertEqual({issue["code"] for issue in report["issues"]},
                         {"duplicate_conflict", "invalid_amount"})
        self.assertEqual(self.mock.inventory[102], 9)
        self.assertEqual(self.mock.inventory[103], 18)

    def test_disappearance_and_confirmed_empty_are_scoped(self):
        self.env["WB_FULL_SNAPSHOT"] = "1"
        self.run_pass()
        self.publish("0000000000001;7\n0000000000003;н/д\n")
        self.mock.inventory[102] = 5
        report = self.run_pass(code=1)
        self.assertEqual((report["missing"], report["updated"], self.mock.inventory[102]), (1, 1, 0))
        self.assertEqual(self.mock.inventory[103], 18)
        self.file.unlink()
        self.assertEqual(self.run_pass(code=1)["issues"][0]["code"], "pass_failed")
        self.run_pass("--confirm-empty")
        self.assertEqual(self.mock.inventory, {101: 0, 102: 0, 103: 0, 104: 33})

    def test_bad_empty_or_unavailable_input_never_writes(self):
        for contents in (b"", "баркод;остаток\n".encode(), b"x;y\n1;2\n",
                         "баркод;остаток\n1;2;3\n".encode(), b"\xff", "баркод;остаток\n1;\"".encode()):
            with self.subTest(contents=contents):
                self.file.write_bytes(contents)
                self.assertEqual(self.run_pass(code=1)["status"], "failed")
        self.file.unlink()
        self.file.mkdir()
        self.assertEqual(self.run_pass(code=1)["status"], "failed")
        self.assertEqual(self.writes(), [])

    def test_partial_stock_error_locates_the_failed_item(self):
        def reject(handler, items):
            if not any(item["chrtId"] == 102 for item in items):
                return False
            if any(item["chrtId"] == 101 for item in items):
                self.mock.inventory[101] = 7
            handler.reply(409, {"code": "InvalidItem"})
            return True

        self.mock.put_hook = reject
        report = self.run_pass(code=1)
        self.assertEqual((report["updated"], report["unchanged"]), (1, 1))
        error, = report["issues"]
        self.assertEqual((error["code"], error["size_id"], error["expected"]), ("wb_rejected", 102, 0))
        self.assertEqual(self.mock.inventory[101], 7)
        self.assertEqual(self.mock.inventory[102], 9)

    def test_bad_item_in_package_is_isolated_by_splitting(self):
        def reject(handler, items):
            if not any(item["chrtId"] == 102 for item in items):
                return False
            handler.reply(409, {"code": "InvalidItem"})
            return True

        self.mock.put_hook = reject
        report = self.run_pass(code=1)
        self.assertEqual(report["updated"], 1)
        self.assertEqual([len(batch) for batch in self.writes()], [2, 1, 1])

    def test_snapshot_changed_during_settle_and_os_read_error(self):
        snapshot = Snapshot(self.file, 1)
        with patch("fbs_sync.feed.time.sleep", side_effect=lambda _: self.publish("100;2\n")):
            with self.assertRaises(Superseded):
                snapshot.capture()
        with patch("fbs_sync.feed.Path.open", side_effect=PermissionError):
            with self.assertRaises(FeedError):
                snapshot.capture()
        self.assertEqual(self.writes(), [])

    def test_full_size_batches_stay_within_contract(self):
        count = 3029
        self.mock.cards = [
            {"nmID": i + 100_000,
             "sizes": [{"chrtID": key, "skus": [str(key)]}
                       for key in range(i, min(i + 100, count + 1))]}
            for i in range(1, count + 1, 100)
        ]
        self.mock.inventory = dict.fromkeys(range(1, count + 1), 0)
        self.publish("".join(f"{key};1\n" for key in range(1, count + 1)))
        self.assertEqual(self.run_pass()["updated"], count)
        self.assertEqual([len(batch) for batch in self.writes()], [1000, 1000, 1000, 29])

    def test_dry_run_and_explicit_warehouse(self):
        self.mock.warehouses.append({"id": 29, "deliveryType": 1})
        report = self.run_pass(code=1)
        self.assertEqual(report["status"], "failed")
        self.env["WB_WAREHOUSE_ID"] = "17"
        report = self.run_pass("--dry-run", "--barcode", "0000000000001")
        self.assertEqual((report["warehouse"], report["planned"], report["updated"]), (17, 1, 0))
        self.assertEqual(self.writes(), [])

    def test_204_without_mutation_is_an_error(self):
        def ignore(handler, _):
            handler.reply(204)
            return True

        self.mock.put_hook = ignore
        report = self.run_pass(code=1)
        self.assertEqual(report["updated"], 0)
        self.assertEqual([(issue["code"], issue["actual"]) for issue in report["issues"]],
                         [("mismatch", 1), ("mismatch", 9)])

    def test_retry_429_observes_cooldown_and_redacts_response(self):
        times = []

        def limit(handler, _):
            times.append(time.monotonic())
            if len(times) != 1:
                return False
            handler.reply(429, {"nested": {"client_secret": "synthetic-echo-secret"},
                                "detail": self.env["WB_API_TOKEN"]},
                          {"X-Ratelimit-Retry": "2.3", "Set-Cookie": "synthetic-cookie"})
            return True

        self.mock.put_hook = limit
        self.assertEqual(self.run_pass()["updated"], 2)
        self.assertGreaterEqual(times[1] - times[0], 2.3)
        log = (self.root / "state/wb.log").read_text(encoding="utf-8")
        for secret in ("synthetic-echo-secret", "synthetic-cookie", self.env["WB_API_TOKEN"]):
            self.assertNotIn(secret, log)

    def test_applied_write_returning_503_is_verified_without_retry(self):
        def ambiguous(handler, items):
            self.mock.inventory.update((item["chrtId"], item["amount"]) for item in items)
            handler.reply(503)
            return True

        self.mock.put_hook = ambiguous
        self.assertEqual(self.run_pass()["updated"], 2)
        self.assertEqual(len(self.writes()), 1)

    def test_401_stops_writes(self):
        def reject(handler, _):
            handler.reply(401)
            return True

        self.env["WB_BATCH_SIZE"] = "1"
        self.mock.put_hook = reject
        report = self.run_pass(code=1)
        self.assertEqual(report["status"], "failed")
        self.assertEqual(len(self.writes()), 1)

    def test_new_snapshot_during_retry_cancels_the_old_values(self):
        def limit_first(handler, _):
            if len(self.writes()) != 1:
                return False
            self.publish("0000000000001;13\n0000000000002;3\n")
            handler.reply(429, headers={"X-Ratelimit-Retry": "2"})
            return True

        self.mock.put_hook = limit_first
        url = self.start_periodic()
        state = self.wait_for(url, lambda value: value["last"] and value["last"]["status"] == "success")
        self.assertEqual(state["last"]["updated"], 2)
        self.assertEqual([[p["amount"] for p in batch] for batch in self.writes()], [[7, 0], [13, 3]])
        self.assertEqual(self.mock.inventory[101], 13)
        with urlopen(url + "/", timeout=2) as response:
            self.assertIn("Обновлено и сверено", response.read().decode())

    def test_periodic_minute_and_status_error_page(self):
        url = self.start_periodic("60")
        state = self.wait_for(url, lambda value: value["last"] and value["last"]["status"] == "success")
        self.assertEqual(state["last"]["updated"], 2)
        self.publish("0000000000001;14\n0000000000002;-1\n")
        start = time.monotonic()
        state = self.wait_for(url, lambda value: value["last"] and value["last"]["status"] == "partial",
                              timeout=75)
        elapsed = time.monotonic() - start
        self.assertGreater(elapsed, 50)
        self.assertLess(elapsed, 68)
        self.assertEqual(state["last"]["updated"], 1)
        self.assertEqual(state["last"]["issues"][0]["lines"], [3])
        self.assertEqual(self.mock.inventory[101], 14)
        with urlopen(url + "/", timeout=2) as response:
            html = response.read().decode()
        self.assertIn("Последний проход завершён", html)
        self.assertIn("0000000000002", html)
