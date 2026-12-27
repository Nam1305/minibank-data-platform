import heapq
import json
import os
import re
import time
from collections.abc import Callable
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import NamedTuple

PREPARED = Path(os.getenv("MINIBANK_PREPARED_DIR", "data/prepared"))
STATE = Path(os.getenv("MINIBANK_STATE_DIR", "data/replay-state"))


def json_lines(path):
    with path.open(encoding="utf-8") as source:
        for line in source:
            yield json.loads(line)


def write_json_lines(path, rows, *, mode=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    output = NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False)
    temp_path = Path(output.name)
    try:
        with output:
            for row in rows:
                output.write(json.dumps(row, ensure_ascii=False) + "\n")
        if mode is not None:
            temp_path.chmod(mode)
        temp_path.replace(path)
    finally:
        temp_path.unlink(missing_ok=True)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def chaos_level():
    level = int(os.getenv("CHAOS_LEVEL", "0"))
    if level not in (0, 1, 2):
        raise ValueError("CHAOS_LEVEL must be 0, 1 or 2")
    return level


def record_chaos(service, action, **details):
    path = Path(os.getenv("MINIBANK_CHAOS_LOG_PATH", "ground_truth/chaos_log.jsonl"))
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as output:
        output.write(json.dumps({"at": utc_now(), "service": service, "action": action, **details}) + "\n")


def replay_bound(name):
    value = os.getenv(name)
    if not value:
        return None
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        raise ValueError(f"{name} needs a timezone offset")
    return timestamp.astimezone(timezone.utc)


def replay_speed():
    speed = float(os.getenv("REPLAY_SPEED", "0"))
    if not 0 <= speed < float("inf"):
        raise ValueError("REPLAY_SPEED must be finite and non-negative")
    return speed


class Stream(NamedTuple):
    """One prepared file and how to deliver its rows."""

    name: str
    # Returning False means the sink already had the row.
    send: Callable
    # Seconds of event time to hold a row back. It must depend only on the row,
    # because a restart rebuilds the same delivery order from the file.
    hold: Callable | None = None
    # Called as on_held(row, held_seconds, behind_seconds) after a held row is sent.
    on_held: Callable | None = None
    # Separates checkpoints of runs whose delivery order or output differs.
    variant: str = ""
    # Event time at which the replay clock starts. Defaults to the first delivery.
    origin: datetime | None = None


def replay(name, send, on_progress=None):
    return replay_all([Stream(name, send)], on_progress)[name]


def replay_all(streams, on_progress=None):
    """Deliver several files on one clock. Each file keeps its own checkpoint."""
    speed = replay_speed()
    delivered = {stream.name: 0 for stream in streams}
    with ExitStack() as stack:
        feeds = [stack.enter_context(open_feed(stream)) for stream in streams]
        started = time.monotonic()
        for offset, stream, row, held, behind, checkpoint, position in heapq.merge(
            *feeds, key=lambda item: item[0]
        ):
            if speed:
                time.sleep(max(0, started + offset / speed - time.monotonic()))
            sent = stream.send({**row, "emitted_at": utc_now()})
            if held and stream.on_held and sent is not False:
                stream.on_held(row, held, behind)
            write_json_lines(checkpoint, [{"rows": position}])
            delivered[stream.name] += 1
            if on_progress:
                on_progress(rows=sum(delivered.values()))
    return delivered


@contextmanager
def open_feed(stream):
    from filelock import FileLock, Timeout

    run_id = os.getenv("REPLAY_RUN_ID", "default")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", run_id):
        raise ValueError("REPLAY_RUN_ID must contain 1–64 letters, digits, underscores or hyphens")
    start, end = replay_bound("REPLAY_START"), replay_bound("REPLAY_END")
    if start is not None and end is not None and start >= end:
        raise ValueError("REPLAY_START must be earlier than REPLAY_END")
    path = PREPARED / f"{stream.name}.jsonl"
    if not path.is_file():
        raise FileNotFoundError(f"{path} is missing. Run prepare-data to create it")
    with path.open("rb") as source:
        file_id = file_digest(source, "sha256").hexdigest()[:16]
        source.seek(0)
        if run_id == "default" and start is None and end is None:
            checkpoint = STATE / f"{stream.name}-{file_id}{stream.variant}.jsonl"
        else:
            window = sha256(f"{start}/{end}".encode()).hexdigest()[:16]
            checkpoint = STATE / "runs" / run_id / f"{stream.name}-{file_id}-{window}{stream.variant}.jsonl"
        checkpoint.parent.mkdir(parents=True, exist_ok=True)
        lock = FileLock(f"{checkpoint}.lock", timeout=0)
        try:
            lock.acquire()
        except Timeout as error:
            raise RuntimeError(f"Replay {run_id}/{stream.name} is already running for these inputs") from error
        try:
            yield pending(stream, source, checkpoint, start, end)
        finally:
            lock.release()


def pending(stream, source, checkpoint, start, end):
    """Yield undelivered rows with their offset in event-time seconds."""
    completed = next(json_lines(checkpoint))["rows"] if checkpoint.exists() else 0
    origin, newest = stream.origin, None
    for position, due, event_time, row in delivery_order(source, start, end, stream.hold):
        behind = (newest - event_time).total_seconds() if newest and newest > event_time else 0
        newest = max(newest, event_time) if newest else event_time
        if position <= completed:
            if stream.origin is not None:
                origin = due
            continue
        if origin is None:
            origin = due
        held = (due - event_time).total_seconds()
        yield (due - origin).total_seconds(), stream, row, held, behind, checkpoint, position


def delivery_order(lines, start, end, hold):
    """Yield (position, due, event_time, row), ordered by event time plus hold time.

    A held row is released before the first row at or after its due time, so it is
    never behind the stream by more than its own hold.
    """
    waiting = []
    position = 0
    for number, line in enumerate(lines):
        row = json.loads(line)
        event_time = datetime.fromisoformat(row["event_time"])
        if end is not None and event_time >= end:
            break
        if start is not None and event_time < start:
            position += 1
            continue
        while waiting and waiting[0][0] <= event_time:
            due, _, released_time, released = heapq.heappop(waiting)
            position += 1
            yield position, due, released_time, released
        due = event_time + timedelta(seconds=hold(row)) if hold else event_time
        heapq.heappush(waiting, (due, number, event_time, row))
    while waiting:
        due, _, released_time, released = heapq.heappop(waiting)
        position += 1
        yield position, due, released_time, released
