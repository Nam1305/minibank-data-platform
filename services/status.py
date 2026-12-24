"""Publish optional aggregate job status for the local dashboard."""

import logging
import os
import time
from functools import wraps
from pathlib import Path

from services.common import utc_now, write_json_lines


def observe(name):
    def decorate(job):
        @wraps(job)
        def run(*args, **kwargs):
            directory = os.getenv("MINIBANK_STATUS_DIR")
            path = Path(directory) / f"{name}.json" if directory else None
            metrics = {"rows": 0}
            last_write = 0.0

            def record(state, **extra):
                nonlocal last_write
                if path is None:
                    return
                try:
                    write_json_lines(path, [{**metrics, **extra, "state": state, "updated": utc_now()}], mode=0o644)
                except OSError as exc:
                    logging.getLogger(__name__).warning("Cannot write dashboard status: %s", type(exc).__name__)
                last_write = time.monotonic()

            def report(**counts):
                metrics.update(counts)
                if time.monotonic() - last_write >= 1.0:
                    record("running")

            record("running")
            try:
                result = job(report, *args, **kwargs)
            except BaseException as exc:
                record("failed", error=type(exc).__name__)
                raise
            record("done")
            return result
        return run
    return decorate
