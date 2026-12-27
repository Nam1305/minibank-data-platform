"""Keep the latest emitted records of each stream for the local dashboard."""

import logging
import os
from collections import defaultdict, deque
from pathlib import Path
from threading import Event, Lock, Thread

from services.common import utc_now, write_json_lines

KEEP = 50
FLUSH_SECONDS = 0.5


class Feed:
    """A no-op unless MINIBANK_STATUS_DIR is set. A failed write never stops the source."""

    def __init__(self, source):
        directory = os.getenv("MINIBANK_STATUS_DIR")
        self.path = Path(directory) / f"{source}.recent.json" if directory else None
        self.entries = defaultdict(lambda: deque(maxlen=KEEP))
        self.totals = defaultdict(int)
        self.lock = Lock()
        self.changed = False
        self.stopped = Event()
        self.writer = Thread(target=self._write_loop, daemon=True)
        if self.path:
            # A thread, so the last record still shows up when a slow replay is waiting.
            self.writer.start()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def add(self, stream, record, *flags):
        if not self.path:
            return
        with self.lock:
            self.totals[stream] += 1
            self.entries[stream].append({"number": self.totals[stream], "at": utc_now(),
                                         "flags": list(flags), "record": dict(record)})
            self.changed = True

    def flag(self, event_id, flag):
        """Mark records already added, for faults known only after delivery."""
        with self.lock:
            for entries in self.entries.values():
                for entry in entries:
                    if entry["record"].get("event_id") == event_id and flag not in entry["flags"]:
                        entry["flags"].append(flag)
                        self.changed = True

    def close(self):
        self.stopped.set()
        if self.path:
            self.writer.join()
            self._write()

    def _write_loop(self):
        while not self.stopped.wait(FLUSH_SECONDS):
            self._write()

    def _write(self):
        with self.lock:
            if not self.changed:
                return
            self.changed = False
            streams = {name: {"total": self.totals[name],
                              "entries": [{**entry, "flags": list(entry["flags"])} for entry in entries]}
                       for name, entries in self.entries.items()}
        try:
            write_json_lines(self.path, [{"updated": utc_now(), "streams": streams}], mode=0o644)
        except OSError as exc:
            logging.getLogger(__name__).warning("Cannot write dashboard feed: %s", type(exc).__name__)
