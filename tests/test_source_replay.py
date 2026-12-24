import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from services import common, prepare


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)
        self.using = patch.multiple(common, PREPARED=self.path, STATE=self.path / "state")
        self.using.start()
        self.addCleanup(self.using.stop)
        rows = [
            {"event_id": str(n), "event_time": f"2022-09-01T0{n}:00:00+00:00"}
            for n in range(3)
        ]
        common.write_json_lines(self.path / "transfers.jsonl", rows)

    def test_restart_retries_failed_delivery_and_keeps_event_id(self):
        attempts = []

        def fail_second(row):
            attempts.append(row["event_id"])
            if row["event_id"] == "1":
                raise OSError("sink unavailable")

        with patch.dict(os.environ, {"REPLAY_RUN_ID": "recovery", "REPLAY_SPEED": "0",
                                    "REPLAY_START": "", "REPLAY_END": ""}):
            with self.assertRaises(OSError):
                common.replay("transfers", fail_second)
            self.assertEqual(attempts, ["0", "1"])
            resumed = []
            self.assertEqual(common.replay("transfers", resumed.append), 2)
            self.assertEqual([row["event_id"] for row in resumed], ["1", "2"])
            self.assertTrue(all("emitted_at" in row for row in resumed))
            self.assertEqual(common.replay("transfers", resumed.append), 0)

    def test_window_boundary_and_independent_run(self):
        with patch.dict(os.environ, {"REPLAY_RUN_ID": "first", "REPLAY_SPEED": "0",
                                    "REPLAY_START": "2022-09-01T01:00:00Z",
                                    "REPLAY_END": "2022-09-01T02:00:00Z"}):
            selected = []
            common.replay("transfers", selected.append)
            self.assertEqual([row["event_id"] for row in selected], ["1"])
            self.assertEqual(common.replay("transfers", selected.append), 0)
            with patch.dict(os.environ, {"REPLAY_END": "2022-09-01T03:00:00Z"}):
                self.assertEqual(common.replay("transfers", lambda row: None), 2)
            with patch.dict(os.environ, {"REPLAY_RUN_ID": "second"}):
                self.assertEqual(common.replay("transfers", lambda row: None), 1)


class AMLPreparationTests(unittest.TestCase):
    def test_date_sample_preserves_ids_and_separates_labels(self):
        with TemporaryDirectory() as temp:
            csv = Path(temp) / "HI-Small_Trans.csv"
            csv.write_text(
                "Timestamp,From Bank,Account,To Bank,Account,Amount Received,Receiving Currency,"
                "Amount Paid,Payment Currency,Payment Format,Is Laundering\n"
                "2022/09/01 13:00,1,001,2,002,2.00,Euro,3.10,US Dollar,Wire,0\n"
                "2022/09/02 14:00,2,002,1,001,3.10,US Dollar,2.00,Euro,Wire,1\n"
                "2022/09/03 19:00,3,003,2,002,4.00,Euro,4.00,Euro,Wire,0\n",
                encoding="utf-8",
            )
            with patch.dict(os.environ, {"MINIBANK_AML_FROM": "", "MINIBANK_AML_TO": "",
                                        "MINIBANK_AML_ROWS": "3"}):
                all_rows, _ = prepare.prepare_transfers(csv)
                with patch.dict(os.environ, {"MINIBANK_AML_FROM": "2022-09-02", "MINIBANK_AML_TO": "2022-09-03"}):
                    rows, labels = prepare.prepare_transfers(csv)
            self.assertEqual(rows, [all_rows[1]])
            self.assertEqual(labels, [{"event_id": rows[0]["event_id"], "is_laundering": True}])
            self.assertEqual((rows[0]["from_account"], rows[0]["to_account"]), ("002", "001"))
            self.assertNotIn("is_laundering", rows[0])
