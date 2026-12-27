import csv
import io
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch
from uuid import NAMESPACE_URL, uuid5

from fastapi import HTTPException

from services import chaos, common, feed, mock_apis, prepare, publish

START = datetime(2019, 1, 1, tzinfo=timezone.utc)
CLEAN = {name: "" for name in ("REPLAY_START", "REPLAY_END", "SETTLEMENT_DATE", "SETTLEMENT_SKIP_DATE",
                               "SETTLEMENT_LATE_DATE", "SETTLEMENT_LATE_HOURS", "MINIBANK_STATUS_DIR")}
CLEAN |= {"REPLAY_RUN_ID": "default", "REPLAY_SPEED": "0", "CHAOS_LEVEL": "0", "SETTLEMENT_RESEND": "0"}


def card_event(number, minutes):
    return {"event_id": str(uuid5(NAMESPACE_URL, str(number))),
            "event_time": (START + timedelta(minutes=minutes)).isoformat(),
            "customer_id": 0, "card_index": 0, "amount": "5.00", "currency": "USD",
            "entry_mode": "Online Transaction" if number % 2 else "Chip Transaction",
            "approved": number % 10 != 0, "errors": [] if number % 10 else ["Bad PIN"]}


class SourceTestCase(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.chaos_log = self.path / "truth" / "chaos_log.jsonl"
        for patcher in (
            patch.multiple(common, PREPARED=self.path, STATE=self.path / "state"),
            patch.object(chaos, "PREPARED", self.path),
            patch.object(publish, "PREPARED", self.path),
            patch.object(mock_apis, "PREPARED", self.path),
            patch.dict(os.environ, {**CLEAN, "MINIBANK_CHAOS_LOG_PATH": str(self.chaos_log)}),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def write_cards(self, rows):
        common.write_json_lines(self.path / "card_transactions.jsonl", rows)
        days = dict.fromkeys(row["event_time"][:10] for row in rows)
        common.write_json_lines(self.path / "settlement_days.jsonl", [
            {"event_date": day, "event_time": f"{day}T00:00:00+00:00"} for day in days])
        common.write_json_lines(self.path / "manifest.json", [{"outputs": {"card_transactions": {
            "first_event_time": rows[0]["event_time"], "last_event_time": rows[-1]["event_time"]}}}])

    def faults(self, action):
        if not self.chaos_log.exists():
            return []
        return [row for row in common.json_lines(self.chaos_log) if row["action"] == action]


class HeldDeliveryTests(SourceTestCase):
    def setUp(self):
        super().setUp()
        self.rows = [card_event(number, number) for number in range(600)]
        self.write_cards(self.rows)

    def deliver(self, send):
        stream = common.Stream("card_transactions", send, hold=chaos.hold_seconds(2),
                               on_held=chaos.record_held("test", feed.Feed("test")), variant="-chaos2")
        return common.replay_all([stream])["card_transactions"]

    def test_reordered_replay_is_complete_and_within_the_watermark(self):
        sent = []
        self.assertEqual(self.deliver(sent.append), 600)
        self.assertEqual({row["event_id"] for row in sent}, {row["event_id"] for row in self.rows})
        times = [datetime.fromisoformat(row["event_time"]) for row in sent]
        self.assertNotEqual(times, sorted(times))
        newest = times[0]
        for time in times:
            newest = max(newest, time)
            self.assertLessEqual(newest - time, timedelta(minutes=30))
        self.assertTrue(self.faults("late"))
        self.assertTrue(self.faults("out_of_order"))
        self.assertTrue(all(300 <= row["held_seconds"] <= 1800 for row in self.faults("late")))
        self.assertTrue(all(0 < row["behind_seconds"] < 300 for row in self.faults("out_of_order")))

    def test_restart_keeps_held_rows_and_the_same_order(self):
        with patch.dict(os.environ, {"REPLAY_RUN_ID": "whole"}):
            whole = []
            self.deliver(lambda row: whole.append(row["event_id"]))
        resumed = []

        def crash_at(limit):
            def send(row):
                if len(resumed) == limit:
                    raise OSError("sink unavailable")
                resumed.append(row["event_id"])
            return send

        for limit in range(50, 600, 50):
            with self.assertRaises(OSError):
                self.deliver(crash_at(limit))
        self.deliver(crash_at(None))
        self.assertEqual(resumed, whole)

    def test_streams_share_a_clock_that_starts_at_each_origin(self):
        common.write_json_lines(self.path / "a.jsonl", [card_event(1, 0), card_event(2, 60)])
        later = [card_event(3, 1_000_030), card_event(4, 1_000_090)]
        common.write_json_lines(self.path / "b.jsonl", later)
        order = []
        common.replay_all([
            common.Stream("a", lambda row: order.append("a")),
            common.Stream("b", lambda row: order.append("b"), origin=START + timedelta(minutes=1_000_000)),
        ])
        self.assertEqual(order, ["a", "b", "a", "b"])


class FakeProducer:
    sent = []

    def __init__(self, **kwargs):
        pass

    def send(self, topic, key, value):
        self.sent.append((topic, key, json.loads(json.dumps(value))))
        return SimpleNamespace(get=lambda timeout: None)

    def close(self, timeout):
        pass


class CardGatewayTests(SourceTestCase):
    def run_gateway(self, level):
        self.write_cards([card_event(number, number) for number in range(1000)])
        FakeProducer.sent = []
        logs = self.path / "logs" / "auth.jsonl"
        with patch.dict(sys.modules, kafka=SimpleNamespace(KafkaProducer=FakeProducer)), \
                patch.dict(os.environ, {"CHAOS_LEVEL": str(level), "MINIBANK_AUTH_LOG_PATH": str(logs),
                                        "KAFKA_BOOTSTRAP_SERVERS": "unused"}):
            publish.card_gateway()
        return [value for _, _, value in FakeProducer.sent], list(common.json_lines(logs))

    def test_clean_run_has_no_faults(self):
        events, logs = self.run_gateway(0)
        self.assertEqual((len(events), len(logs)), (900, 1000))
        self.assertTrue(all(row["approved"] and "channel" not in row for row in events))
        self.assertFalse(self.chaos_log.exists())

    def test_level_two_matches_the_chaos_log(self):
        events, logs = self.run_gateway(2)
        ids = [row["event_id"] for row in events if row["amount"] != "invalid"]
        dropped = {row["event_id"] for row in self.faults("drop")}
        approved = {row["event_id"] for row in logs if row["approved"]}
        self.assertTrue(dropped)
        self.assertEqual(approved - set(ids), dropped)
        duplicates = [row for row in self.faults("duplicate") if row["topic"] == "card.transactions"]
        self.assertEqual(len(ids) - len(set(ids)), len(duplicates))
        change, = self.faults("schema_change")
        for row in events + logs:
            changed = datetime.fromisoformat(row["event_time"]) >= datetime.fromisoformat(change["effective_from"])
            self.assertEqual("channel" in row, changed)


class SettlementTests(SourceTestCase):
    def setUp(self):
        super().setUp()
        self.write_cards([card_event(number, number * 180) for number in range(24)])
        self.uploads, self.clock = [], 0.0

    def run_settlement(self, **env):
        def put_object(Key, Body, **kwargs):
            self.uploads.append((Key[-14:-4], self.clock, Body.decode()))

        def sleep(seconds):
            self.clock += seconds

        modules = {"boto3": SimpleNamespace(client=lambda *args, **kwargs: SimpleNamespace(put_object=put_object)),
                   "botocore": SimpleNamespace(), "botocore.config": SimpleNamespace(Config=lambda **kwargs: None)}
        with patch.dict(sys.modules, modules), \
                patch.object(common, "time", SimpleNamespace(sleep=sleep, monotonic=lambda: self.clock)), \
                patch.dict(os.environ, {"MINIBANK_S3_ENDPOINT": "unused", "MINIBANK_S3_BUCKET": "bank", **env}):
            publish.settlement_files()

    def test_immediate_run_uploads_every_day_each_time(self):
        self.run_settlement()
        self.run_settlement()
        self.assertEqual([day for day, _, _ in self.uploads], ["2019-01-01", "2019-01-02", "2019-01-03"] * 2)
        rows = list(csv.DictReader(io.StringIO(self.uploads[0][2])))
        self.assertEqual(int(rows[-1]["row_count"]), len(rows) - 1)

    def test_paced_run_waits_for_the_day_to_close(self):
        self.run_settlement(REPLAY_SPEED="3600", SETTLEMENT_LATE_DATE="2019-01-01", SETTLEMENT_LATE_HOURS="30")
        self.assertEqual([(day, at) for day, at, _ in self.uploads],
                         [("2019-01-02", 48.0), ("2019-01-01", 54.0), ("2019-01-03", 72.0)])
        self.assertEqual(self.faults("late_file")[0]["key"], "landing/settlement/2019-01-01.csv")

    def test_late_file_needs_pacing(self):
        with self.assertRaises(ValueError):
            self.run_settlement(SETTLEMENT_LATE_DATE="2019-01-01")

    def test_replay_window_limits_the_days(self):
        self.run_settlement(REPLAY_START="2019-01-02T00:00:00Z", REPLAY_END="2019-01-03T00:00:00Z")
        self.assertEqual([day for day, _, _ in self.uploads], ["2019-01-02"])


class ApiTests(SourceTestCase):
    def setUp(self):
        super().setUp()
        mock_apis.request_counts.clear()
        mock_apis.recent_credit_requests.clear()
        common.write_json_lines(self.path / "credit_scores.jsonl",
                                [{"customer_id": n, "fico_score": 700 + n} for n in range(5)])

    def status(self):
        try:
            mock_apis.get_scores(page=1, page_size=2)
            return 200
        except HTTPException as error:
            return error.status_code

    def test_pages_cover_every_score_once(self):
        page, seen = 1, []
        while page:
            body = mock_apis.get_scores(page=page, page_size=2)
            seen += [row["customer_id"] for row in body["scores"]]
            page = body["next_page"]
        self.assertEqual(seen, [0, 1, 2, 3, 4])

    def test_rate_limit(self):
        with patch.dict(os.environ, MINIBANK_CREDIT_RPM="2"):
            self.assertEqual([self.status() for _ in range(3)], [200, 200, 429])

    def test_fault_schedule(self):
        with patch.dict(os.environ, CHAOS_LEVEL="1"):
            self.assertEqual([n for n in range(21) if self.status() == 429], [0, 10, 20])
        mock_apis.request_counts.clear()
        with patch.dict(os.environ, CHAOS_LEVEL="2", CHAOS_TIMEOUT_SECONDS="7"), \
                patch.object(mock_apis, "sleep") as sleep:
            codes = [self.status() for _ in range(16)]
        self.assertEqual({n: code for n, code in enumerate(codes) if code != 200}, {0: 500, 5: 429, 10: 504, 15: 500})
        sleep.assert_called_once_with(7.0)

    def test_fx_rates_are_cached(self):
        rates = [{"date": "2022-09-02", "base": "USD", "quote": "EUR", "rate": 1.0}]
        with patch.object(mock_apis, "STATE", self.path), \
                patch.object(mock_apis, "urlopen", side_effect=lambda *a, **k: io.BytesIO(json.dumps(rates).encode())) as get:
            day = datetime(2022, 9, 2).date()
            first, second = (mock_apis.get_rates(on=day, base="USD") for _ in range(2))
        self.assertEqual(first, second)
        self.assertEqual(first["rates"], rates)
        get.assert_called_once()


class CoreChangeTests(unittest.TestCase):
    def test_changes_follow_openings_and_closed_cards_stay_unused(self):
        events = [card_event(1, 0), {**card_event(2, 60 * 24 * 100), "card_index": 1}]
        cards = [{"customer_id": 0, "card_index": n, "opened_on": opened, "credit_limit": "500"}
                 for n, opened in enumerate(("2015-01-01", "2019-02-01"))]
        addresses = [{"address": name, "city": name, "state": name} for name in "ABCD"]
        rows = prepare.core_changes(events, [{"customer_id": 0}], cards, addresses)
        self.assertEqual(rows, sorted(rows, key=lambda row: row["event_time"]))
        by_action = {row["action"]: row for row in rows}
        self.assertEqual({action: row["min_level"] for action, row in by_action.items()},
                         {"card_opened": 0, "customer_moved": 1, "credit_limit_changed": 1, "card_closed": 2})
        self.assertEqual(by_action["card_opened"]["card_index"], 1)
        self.assertEqual(by_action["customer_moved"]["address"], "C")
        self.assertEqual(by_action["card_closed"]["card_index"], 0)
        self.assertGreater(by_action["card_closed"]["event_time"], events[0]["event_time"])


if __name__ == "__main__":
    unittest.main()
