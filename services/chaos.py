"""Deterministic fault choices, so the same input and level give the same faults."""

from datetime import datetime
from hashlib import sha256

from services.common import PREPARED, json_lines, record_chaos

LATE_SECONDS = 300


def draw(kind, event_id):
    return int(sha256(f"{kind}/{event_id}".encode()).hexdigest()[:8], 16)


def hold_seconds(level):
    """Level 1 swaps nearby events (1-4 minutes). Level 2 also delays some by 5-30 minutes."""
    if level == 0:
        return None

    def hold(row):
        event_id = row["event_id"]
        if level == 2 and draw("late", event_id) % 20 == 0:
            return LATE_SECONDS + draw("late-by", event_id) % (1800 - LATE_SECONDS + 1)
        if draw("out-of-order", event_id) % 10 == 0:
            return 60 + draw("out-of-order-by", event_id) % 181
        return 0

    return hold


def record_held(service, feed, **details):
    def record(row, held, behind):
        if held >= LATE_SECONDS:
            action = "late"
        elif behind:
            action = "out_of_order"
        else:
            return  # Nothing overtook the row, so consumers see it in order.
        record_chaos(service, action, event_id=row["event_id"], held_seconds=held,
                     behind_seconds=behind, **details)
        feed.flag(row["event_id"], action)

    return record


def schema_change_time(name):
    """Halfway through the prepared file, so both schema versions appear in one replay."""
    outputs = next(json_lines(PREPARED / "manifest.json"))["outputs"][name]
    if "first_event_time" not in outputs:
        return None
    first, last = (datetime.fromisoformat(outputs[key]) for key in ("first_event_time", "last_event_time"))
    return first + (last - first) / 2
