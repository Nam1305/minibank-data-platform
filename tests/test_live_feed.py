import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from services import feed
from ui import server


class LiveFeedTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        for patcher in (patch.dict(os.environ, MINIBANK_STATUS_DIR=str(self.path)),
                        patch.object(server, "STATUS", self.path)):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_dashboard_reads_the_latest_records_with_flags(self):
        with feed.Feed("card-gateway") as live:
            for number in range(feed.KEEP + 5):
                live.add("card.transactions", {"event_id": str(number)})
            live.flag(str(feed.KEEP + 4), "late")
        stream = server.live_feed()["streams"]["card.transactions"]
        self.assertEqual(stream["total"], feed.KEEP + 5)
        self.assertEqual(len(stream["entries"]), feed.KEEP)
        self.assertEqual(stream["entries"][-1]["flags"], ["late"])
        self.assertEqual(stream["entries"][0]["flags"], [])

    def test_missing_or_broken_files_give_an_empty_feed(self):
        (self.path / "card-gateway.recent.json").write_text("{broken", encoding="utf-8")
        self.assertEqual(server.live_feed()["streams"], {})

    def test_write_failure_does_not_reach_the_source(self):
        with patch.object(feed, "write_json_lines", side_effect=OSError), self.assertLogs(feed.__name__, "WARNING"):
            with feed.Feed("card-gateway") as live:
                live.add("card.transactions", {"event_id": "1"})

    def test_disabled_without_a_status_directory(self):
        with patch.dict(os.environ, MINIBANK_STATUS_DIR=""), feed.Feed("card-gateway") as live:
            live.add("card.transactions", {"event_id": "1"})
        self.assertEqual(list(self.path.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
