import json
import os
import re
import time
from datetime import datetime, timezone
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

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


def replay(name, send, on_progress=None):
    from filelock import FileLock, Timeout

    run_id = os.getenv("REPLAY_RUN_ID", "default")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", run_id):
        raise ValueError("REPLAY_RUN_ID must contain 1–64 letters, digits, underscores or hyphens")
    start, end = replay_bound("REPLAY_START"), replay_bound("REPLAY_END")
    if start is not None and end is not None and start >= end:
        raise ValueError("REPLAY_START must be earlier than REPLAY_END")
    speed = float(os.getenv("REPLAY_SPEED", "0"))
    if not 0 <= speed < float("inf"):
        raise ValueError("REPLAY_SPEED must be finite and non-negative")
    path = PREPARED / f"{name}.jsonl"
    with path.open("rb") as source:
        file_id = file_digest(source, "sha256").hexdigest()[:16]
        source.seek(0)
        if run_id == "default" and start is None and end is None:
            checkpoint = STATE / f"{name}-{file_id}.jsonl"
        else:
            window = sha256(f"{start}/{end}".encode()).hexdigest()[:16]
            checkpoint = STATE / "runs" / run_id / f"{name}-{file_id}-{window}.jsonl"
        checkpoint.parent.mkdir(parents=True, exist_ok=True)
        lock = FileLock(f"{checkpoint}.lock", timeout=0)
        try:
            lock.acquire()
        except Timeout as error:
            raise RuntimeError(f"Replay {run_id}/{name} is already running for these inputs") from error
        try:
            return deliver(source, checkpoint, start, end, speed, send, on_progress)
        finally:
            lock.release()


def deliver(source, checkpoint, start, end, speed, send, on_progress):
    completed = next(json_lines(checkpoint))["rows"] if checkpoint.exists() else 0
    first_event = None
    started = time.monotonic()
    delivered = 0
    for position, line in enumerate(source, start=1):
        if position <= completed:
            continue
        row = json.loads(line)
        event_time = datetime.fromisoformat(row["event_time"])
        if end is not None and event_time >= end:
            break
        if start is not None and event_time < start:
            continue
        if first_event is None:
            first_event = event_time
            started = time.monotonic()
        if speed:
            delay = (event_time - first_event).total_seconds() / speed
            time.sleep(max(0, started + delay - time.monotonic()))
        send({**row, "emitted_at": utc_now()})
        write_json_lines(checkpoint, [{"rows": position}])
        delivered += 1
        if on_progress:
            on_progress(rows=delivered)
    return delivered
