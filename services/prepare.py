"""Create small, label-free replay inputs from the original CSVs."""

import csv
import os
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from itertools import islice
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from services.common import PREPARED, write_json_lines
from services.status import observe


def date_range(prefix):
    start = os.getenv(f"{prefix}_FROM")
    end = os.getenv(f"{prefix}_TO")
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


def prepare_cards(folder):
    users_limit = positive_limit("MINIBANK_SAMPLE_USERS", 8)
    per_user = positive_limit("MINIBANK_CARD_ROWS_PER_USER", 500)
    scan_limit = positive_limit("MINIBANK_CARD_SCAN_ROWS", 250_000)
    start, end = date_range("MINIBANK_CARD")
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
    customers, scores = [], []
    for index, row in csv_rows(folder / "sd254_users.csv", ("Address", "City", "State", "FICO Score")):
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
    return {
        "card_transactions": sorted(events, key=lambda row: row["event_time"]),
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
        write_json_lines(PREPARED / f"{name}.jsonl", rows)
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
