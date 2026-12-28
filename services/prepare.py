"""Create small, label-free replay inputs from the original CSVs."""

import csv
import os
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from itertools import islice
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from services.common import PREPARED, write_json_lines
from services.status import observe


def date_range(prefix, default_start="", default_end=""):
    start = os.getenv(f"{prefix}_FROM", default_start)
    end = os.getenv(f"{prefix}_TO", default_end)
    bounds = (date.fromisoformat(start) if start else date.min,
              date.fromisoformat(end) if end else date.max)
    if bounds[0] >= bounds[1]:
        raise ValueError(f"{prefix}_FROM must be earlier than {prefix}_TO")
    return bounds


def positive_limit(name, default):
    value = int(os.getenv(name, str(default)))
    if value < 1:
        raise ValueError(f"{name} must be positive")
    return value


def csv_rows(path, required):
    with path.open(encoding="utf-8-sig", newline="") as source:
        rows = csv.DictReader(source)
        headings = rows.fieldnames or []
        if headings.count("Account") == 2 and "Account.1" not in headings:
            receiver_index = len(headings) - 1 - headings[::-1].index("Account")
            headings[receiver_index] = "Account.1"
        missing = set(required) - set(rows.fieldnames or [])
        if missing:
            raise ValueError(f"{path.name} is missing fields: {sorted(missing)}")
        yield from enumerate(rows)


def money(value):
    amount = Decimal(value.replace("$", "").replace(",", ""))
    if not amount.is_finite():
        raise ValueError("Source amount must be finite")
    return format(amount, "f")


def binary_label(value, negative, positive):
    value = value.strip().lower()
    if value not in (negative, positive):
        raise ValueError("Unexpected classification label in raw data")
    return value == positive


def core_changes(events, customers, cards, addresses):
    """Card openings from the source data, plus simulated changes that need CHAOS_LEVEL >= min_level."""
    first, last = (datetime.fromisoformat(row["event_time"]) for row in (events[0], events[-1]))
    last_used = {(row["customer_id"], row["card_index"]): datetime.fromisoformat(row["event_time"])
                 for row in events}
    opened = {(row["customer_id"], row["card_index"]):
              datetime.fromisoformat(row["opened_on"]).replace(tzinfo=timezone.utc) for row in cards}
    changes = []

    def add(action, at, min_level, customer_id, **fields):
        at = at.replace(microsecond=0).isoformat()
        event_id = uuid5(NAMESPACE_URL, f"core-change/{action}/{customer_id}/{fields.get('card_index')}/{at}")
        changes.append({"event_id": str(event_id), "event_time": at, "action": action,
                        "min_level": min_level, "customer_id": customer_id, **fields})

    for (customer_id, card_index), at in opened.items():
        if at > first:
            add("card_opened", at, 0, customer_id, card_index=card_index)
    day = timedelta(days=1)
    for number, customer in enumerate(customers, start=1):
        customer_id = customer["customer_id"]
        own = [row for row in cards if row["customer_id"] == customer_id]
        at = first + (last - first) * number / (len(customers) + 1)
        # Another address from the same file keeps the values realistic.
        address = addresses[(customer_id + len(addresses) // 2) % len(addresses)]
        joined = min(opened[customer_id, row["card_index"]] for row in own)
        add("customer_moved", max(at, joined + day), 1, customer_id, **address)
        card = min(own, key=lambda row: opened[customer_id, row["card_index"]])
        add("credit_limit_changed", max(at, joined) + day, 1, customer_id, card_index=card["card_index"],
            credit_limit=format(Decimal(card["credit_limit"]) + 1000, "f"))
        if customer_id % 4 == 0 and len(own) > 1:
            # Close a card only after its last transaction in the sample.
            idle_since = {row["card_index"]: max(first, opened[customer_id, row["card_index"]],
                                                 last_used.get((customer_id, row["card_index"]), first))
                          for row in own}
            card_index = min(idle_since, key=idle_since.get)
            add("card_closed", idle_since[card_index] + 2 * day, 2, customer_id, card_index=card_index)
    return sorted(changes, key=lambda row: row["event_time"])


def prepare_cards(folder):
    users_limit = positive_limit("MINIBANK_SAMPLE_USERS", 8)
    per_user = positive_limit("MINIBANK_CARD_ROWS_PER_USER", 500)
    scan_limit = positive_limit("MINIBANK_CARD_SCAN_ROWS", 250_000)
    start, end = date_range("MINIBANK_CARD", "2019-01-01", "2020-03-01")
    required = ("User", "Card", "Year", "Month", "Day", "Time", "Amount", "Use Chip",
                "Merchant Name", "Merchant City", "Merchant State", "MCC", "Errors?", "Is Fraud?")
    events, labels, counts = [], [], Counter()
    rows = csv_rows(folder / "credit_card_transactions-ibm_v2.csv", required)
    for index, row in islice(rows, scan_limit):
        customer_id = int(row["User"])
        if customer_id >= users_limit or counts[customer_id] >= per_user:
            continue
        event_date = date(int(row["Year"]), int(row["Month"]), int(row["Day"]))
        if not start <= event_date < end:
            continue
        counts[customer_id] += 1
        hour, minute = map(int, row["Time"].split(":"))
        event_time = datetime(event_date.year, event_date.month, event_date.day,
                              hour, minute, tzinfo=timezone.utc).isoformat()
        event_id = str(uuid5(NAMESPACE_URL,
                             f"ibm-card/{index}/{customer_id}/{row['Card']}/{event_time}/{row['Amount']}"))
        events.append({
            "event_id": event_id,
            "event_time": event_time,
            "customer_id": customer_id,
            "card_index": int(row["Card"]),
            "amount": money(row["Amount"]),
            "currency": "USD",
            "mcc": row["MCC"],
            "entry_mode": row["Use Chip"],
            "merchant_id": row["Merchant Name"],
            "merchant_city": row["Merchant City"] or None,
            "merchant_state": row["Merchant State"] or None,
            "approved": not row["Errors?"].strip(),
            "errors": [error.strip() for error in row["Errors?"].split(",") if error.strip()],
        })
        labels.append({"event_id": event_id, "is_fraud": binary_label(row["Is Fraud?"], "no", "yes")})
        if len(events) == users_limit * per_user:
            break
    if not events:
        raise ValueError("No card transactions matched the sample")
    customers, scores, addresses = [], [], []
    for index, row in csv_rows(folder / "sd254_users.csv", ("Address", "City", "State", "FICO Score")):
        addresses.append({"address": row["Address"], "city": row["City"], "state": row["State"]})
        if index in counts:
            customers.append({"customer_id": index, "address": row["Address"],
                              "city": row["City"], "state": row["State"]})
            scores.append({"customer_id": index, "fico_score": int(row["FICO Score"])})
    cards = [
        {"customer_id": int(row["User"]), "card_index": int(row["CARD INDEX"]),
         "brand": row["Card Brand"], "card_type": row["Card Type"],
         "opened_on": datetime.strptime(row["Acct Open Date"], "%m/%Y").date().isoformat(),
         "credit_limit": money(row["Credit Limit"])}
        for _, row in csv_rows(folder / "sd254_cards.csv",
                              ("User", "CARD INDEX", "Card Brand", "Card Type", "Acct Open Date", "Credit Limit"))
        if int(row["User"]) in counts
    ]
    card_keys = {(row["customer_id"], row["card_index"]) for row in cards}
    if len(customers) != len(counts) or any(
        (row["customer_id"], row["card_index"]) not in card_keys for row in events
    ):
        raise ValueError("Card sample contains customer or card IDs missing from the master files")
    events.sort(key=lambda row: row["event_time"])
    days = dict.fromkeys(row["event_time"][:10] for row in events)
    return {
        "card_transactions": events,
        "core_changes": core_changes(events, customers, cards, addresses),
        "settlement_days": [{"event_date": day, "event_time": f"{day}T00:00:00+00:00"} for day in days],
        "customers": customers,
        "cards": cards,
        "credit_scores": scores,
    }, labels


def prepare_transfers(path):
    if not path.is_file():
        if os.getenv("MINIBANK_REQUIRE_IBM_AML") == "1":
            raise FileNotFoundError(path)
        print(f"IBM AML not found at {path}. Preparing the card domain only.")
        return [], []
    max_rows = positive_limit("MINIBANK_AML_ROWS", 2000)
    start, end = date_range("MINIBANK_AML")
    events, labels = [], []
    for index, row in csv_rows(path, ("Timestamp", "From Bank", "Account", "To Bank", "Account.1",
                                      "Amount Paid", "Payment Currency", "Amount Received",
                                      "Receiving Currency", "Payment Format", "Is Laundering")):
        timestamp = datetime.fromisoformat(row["Timestamp"].replace("/", "-")).replace(tzinfo=timezone.utc)
        if not start <= timestamp.date() < end:
            continue
        event_id = str(uuid5(NAMESPACE_URL, f"ibm-aml-hi-small/{index}/{row['From Bank']}/{row['Account']}/"
                                             f"{row['To Bank']}/{row['Account.1']}/{timestamp}/{row['Amount Paid']}"))
        events.append({
            "event_id": event_id, "event_time": timestamp.isoformat(),
            "from_bank": row["From Bank"], "from_account": row["Account"],
            "to_bank": row["To Bank"], "to_account": row["Account.1"],
            "amount_paid": money(row["Amount Paid"]), "payment_currency": row["Payment Currency"],
            "amount_received": money(row["Amount Received"]), "receiving_currency": row["Receiving Currency"],
            "payment_format": row["Payment Format"],
        })
        labels.append({"event_id": event_id, "is_laundering": binary_label(row["Is Laundering"], "0", "1")})
        if len(events) == max_rows:
            break
    if not events:
        raise ValueError("No IBM AML transactions matched the sample")
    return sorted(events, key=lambda row: row["event_time"]), labels


@observe("prepare-data")
def main(report):
    raw = Path(os.getenv("MINIBANK_RAW_DIR", "data/raw"))
    truth = Path(os.getenv("MINIBANK_TRUTH_DIR", "ground_truth"))
    batches, card_labels = prepare_cards(raw / "ibm_credit_card")
    batches["transfers"], transfer_labels = prepare_transfers(raw / "ibm_aml" / "HI-Small_Trans.csv")
    metadata = {}
    for name, rows in batches.items():
        # The reconciliation preview reads the prepared card events as the Spark user.
        mode = 0o644 if name == "card_transactions" else None
        write_json_lines(PREPARED / f"{name}.jsonl", rows, mode=mode)
        metadata[name] = {"rows": len(rows)}
        if rows and "event_time" in rows[0]:
            metadata[name].update(first_event_time=rows[0]["event_time"], last_event_time=rows[-1]["event_time"])
        print(f"Prepared {name}: {len(rows)}")
    write_json_lines(truth / "card_fraud.jsonl", card_labels)
    write_json_lines(truth / "aml.jsonl", transfer_labels)
    write_json_lines(PREPARED / "manifest.json", [{"contract": "sources-v1", "outputs": metadata}], mode=0o644)
    write_json_lines(truth / "label_summary.json", [{
        "card_fraud": {"rows": len(card_labels), "positive": sum(row["is_fraud"] for row in card_labels)},
        "aml": {"rows": len(transfer_labels), "positive": sum(row["is_laundering"] for row in transfer_labels)},
    }])
    report(rows=sum(len(rows) for rows in batches.values()))


if __name__ == "__main__":
    main()
