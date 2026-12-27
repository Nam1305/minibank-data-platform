"""Publish the prepared inputs through the simulated source systems."""

import argparse
import csv
import io
import json
import os
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from services.chaos import draw, hold_seconds, record_held, schema_change_time
from services.common import (PREPARED, Stream, chaos_level, json_lines, record_chaos, replay_all,
                             replay_bound, replay_speed)
from services.feed import Feed
from services.status import observe

INSERT_CUSTOMER = """
    INSERT INTO customers (customer_id, address, city, state)
    VALUES (%(customer_id)s, %(address)s, %(city)s, %(state)s) ON CONFLICT DO NOTHING
"""
INSERT_CARD = """
    INSERT INTO cards (customer_id, card_index, brand, card_type, opened_on, credit_limit)
    SELECT %(customer_id)s, %(card_index)s, %(brand)s, %(card_type)s, %(opened_on)s, %(credit_limit)s
    WHERE NOT EXISTS (
        SELECT 1 FROM minibank_replay.closed_cards
        WHERE customer_id = %(customer_id)s AND card_index = %(card_index)s
    ) ON CONFLICT DO NOTHING
"""
# Each statement changes nothing when it is repeated, so a rerun adds no CDC events.
CUSTOMER_CHANGES = {
    "customer_moved": """
        UPDATE customers SET address = %(address)s, city = %(city)s, state = %(state)s
        WHERE customer_id = %(customer_id)s
          AND (address, city, state) IS DISTINCT FROM (%(address)s, %(city)s, %(state)s)
    """,
    "credit_limit_changed": """
        UPDATE cards SET credit_limit = %(credit_limit)s
        WHERE customer_id = %(customer_id)s AND card_index = %(card_index)s
          AND credit_limit IS DISTINCT FROM %(credit_limit)s::numeric
    """,
    "card_closed": """
        WITH closed AS (
            DELETE FROM cards WHERE customer_id = %(customer_id)s AND card_index = %(card_index)s
            RETURNING customer_id, card_index
        )
        INSERT INTO minibank_replay.closed_cards SELECT * FROM closed
    """,
}
TRANSFER_FIELDS = ("event_id", "event_time", "emitted_at", "from_bank", "from_account", "to_bank", "to_account",
                   "amount_paid", "payment_currency", "amount_received", "receiving_currency", "payment_format")


@observe("core-banking")
def core_banking(report):
    import psycopg

    level = chaos_level()
    run_id = os.getenv("REPLAY_RUN_ID", "default")
    customers = {row["customer_id"]: row for row in json_lines(PREPARED / "customers.jsonl")}
    cards = {(row["customer_id"], row["card_index"]): row for row in json_lines(PREPARED / "cards.jsonl")}
    start = replay_bound("REPLAY_START")
    opened_later = {
        (row["customer_id"], row["card_index"]) for row in json_lines(PREPARED / "core_changes.jsonl")
        if row["action"] == "card_opened"
        and (start is None or datetime.fromisoformat(row["event_time"]) >= start)
    }
    snapshot = [row for key, row in cards.items() if key not in opened_later]
    joins_later = {customer_id for customer_id, _ in opened_later} - {row["customer_id"] for row in snapshot}
    changes_schema_at = schema_change_time("transfers") if level == 2 else None
    schema_changed = False
    # Customer and card changes share the card gateway's clock, not the transfer calendar.
    manifest = next(json_lines(PREPARED / "manifest.json"))["outputs"]
    first_card_event = datetime.fromisoformat(manifest["card_transactions"]["first_event_time"])
    cards_origin = max(first_card_event, start) if start else first_card_event

    with Feed("core-banking") as feed, psycopg.connect(connect_timeout=10) as db:
        with db.transaction(), db.cursor() as cursor:
            cursor.execute(Path(__file__).with_name("core_banking.sql").read_text(encoding="utf-8"))
            cursor.executemany(INSERT_CUSTOMER, [row for key, row in customers.items() if key not in joins_later])
            cursor.executemany(INSERT_CARD, snapshot)

        def apply_change(row):
            if row["min_level"] > level:
                return False
            action = row["action"]
            shown = {key: value for key, value in row.items() if key != "min_level"}
            with db.transaction(), db.cursor() as cursor:
                if action == "card_opened":
                    cursor.execute(INSERT_CUSTOMER, customers[row["customer_id"]])
                    cursor.execute(INSERT_CARD, cards[row["customer_id"], row["card_index"]])
                    opened = cursor.rowcount == 1
                    if opened:
                        feed.add("core.changes", shown)
                    return opened
                cursor.execute(CUSTOMER_CHANGES[action], row)
                changed = cursor.rowcount == 1
            if changed:
                record_chaos("core-banking", action, run_id=run_id, event_id=row["event_id"],
                             customer_id=row["customer_id"], card_index=row.get("card_index"))
                feed.add("core.changes", shown, "simulated")
            return changed

        def add_transfer_column():
            with db.transaction(), db.cursor() as cursor:
                cursor.execute("""
                    SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'public' AND table_name = 'transfers' AND column_name = 'is_cross_bank'
                """)
                if cursor.fetchone():
                    return
                cursor.execute("ALTER TABLE transfers ADD COLUMN is_cross_bank boolean")
            record_chaos("core-banking", "schema_change", run_id=run_id, table="public.transfers",
                         added="is_cross_bank", effective_from=changes_schema_at.isoformat())

        def insert_transfer(row):
            nonlocal schema_changed
            fields, flags = TRANSFER_FIELDS, []
            if changes_schema_at and datetime.fromisoformat(row["event_time"]) >= changes_schema_at:
                if not schema_changed:
                    add_transfer_column()
                    schema_changed = True
                    flags.append("schema_change")
                row["is_cross_bank"] = row["from_bank"] != row["to_bank"]
                fields += ("is_cross_bank",)
            insert = (f"INSERT INTO transfers ({', '.join(fields)}) "
                      f"VALUES ({', '.join(f'%({field})s' for field in fields)}) ON CONFLICT DO NOTHING")
            invalid = None
            if level == 2 and draw("invalid", row["event_id"]) % 50 == 0:
                # The primary key rules out a second copy, so the bad record gets its own ID.
                invalid = {**row, "event_id": str(uuid5(NAMESPACE_URL, f"invalid/{row['event_id']}")),
                           "amount_paid": f"-{row['amount_paid']}"}
            with db.transaction(), db.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO bank_accounts (bank_id, account_id) VALUES (%s, %s)
                    ON CONFLICT DO NOTHING
                """, [(row["from_bank"], row["from_account"]), (row["to_bank"], row["to_account"])])
                cursor.execute(insert, row)
                inserted = cursor.rowcount == 1
                invalid_inserted = False
                if invalid:
                    cursor.execute(insert, invalid)
                    invalid_inserted = cursor.rowcount == 1
            if inserted:
                feed.add("public.transfers", row, *flags)
            if invalid_inserted:
                feed.add("public.transfers", invalid, "invalid_amount")
                record_chaos("core-banking", "invalid_amount", run_id=run_id, event_id=invalid["event_id"],
                             source_event_id=row["event_id"], table="public.transfers")
            return inserted

        variant = f"-chaos{level}" if level else ""
        delivered = replay_all([
            Stream("core_changes", apply_change, variant=variant, origin=cards_origin),
            Stream("transfers", insert_transfer, hold=hold_seconds(level), variant=variant,
                   on_held=record_held("core-banking", feed, run_id=run_id, table="public.transfers")),
        ], on_progress=report)
    print(f"Core banking replay finished: {delivered['transfers']} transfer records and "
          f"{delivered['core_changes']} customer or card changes processed")


@observe("card-gateway")
def card_gateway(report):
    from kafka import KafkaProducer

    level = chaos_level()
    run_id = os.getenv("REPLAY_RUN_ID", "default")
    changes_schema_at = schema_change_time("card_transactions") if level == 2 else None
    schema_changed = False
    logs = Path(os.environ["MINIBANK_AUTH_LOG_PATH"])
    logs.parent.mkdir(parents=True, exist_ok=True)
    producer = KafkaProducer(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        acks="all",
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    try:
        with Feed("card-gateway") as feed, logs.open("a", encoding="utf-8") as auth_logs:
            def publish(row):
                nonlocal schema_changed
                event_id = row["event_id"]
                flags = []
                if changes_schema_at and datetime.fromisoformat(row["event_time"]) >= changes_schema_at:
                    row["channel"] = "online" if row["entry_mode"].startswith("Online") else "in_store"
                    if not schema_changed:
                        record_chaos("card-gateway", "schema_change", run_id=run_id, added="channel",
                                     effective_from=changes_schema_at.isoformat())
                        schema_changed = True
                        flags.append("schema_change")
                number = int(event_id[:8], 16)
                duplicate = level > 0 and number % 20 == 0
                auth_logs.write((json.dumps(row) + "\n") * (2 if duplicate else 1))
                auth_logs.flush()
                os.fsync(auth_logs.fileno())
                feed.add("card.auth_logs", row, *flags)
                if duplicate:
                    feed.add("card.auth_logs", row, "duplicate")
                    record_chaos("card-gateway", "duplicate", run_id=run_id, event_id=event_id,
                                 topic="card.auth_logs")
                if not row["approved"]:
                    return
                topic = "card.transactions"
                key = f"{row['customer_id']}:{row['card_index']}".encode()
                if level == 2 and number % 25 == 0:
                    record_chaos("card-gateway", "drop", run_id=run_id, event_id=event_id, topic=topic)
                    feed.add(topic, row, "drop")
                    return
                producer.send(topic, key=key, value=row).get(timeout=15)
                feed.add(topic, row, *flags)
                if duplicate:
                    producer.send(topic, key=key, value=row).get(timeout=15)
                    feed.add(topic, row, "duplicate")
                    record_chaos("card-gateway", "duplicate", run_id=run_id, event_id=event_id, topic=topic)
                elif level == 2 and number % 31 == 0:
                    invalid = {**row, "amount": "invalid"}
                    producer.send(topic, key=key, value=invalid).get(timeout=15)
                    feed.add(topic, invalid, "invalid_amount")
                    record_chaos("card-gateway", "invalid_amount", run_id=run_id, event_id=event_id, topic=topic)

            delivered = replay_all([
                Stream("card_transactions", publish, hold=hold_seconds(level),
                       on_held=record_held("card-gateway", feed, run_id=run_id),
                       variant=f"-chaos{level}" if level else ""),
            ], on_progress=report)["card_transactions"]
    finally:
        producer.close(timeout=15)
    print(f"Card gateway replay finished: {delivered} authorization attempts processed")


@observe("settlement-file")
def settlement_files(report):
    with Feed("settlement-file") as feed:
        publish_settlement(report, feed)


def publish_settlement(report, feed):
    import boto3
    from botocore.config import Config

    def day(name):
        value = os.getenv(name)
        return date.fromisoformat(value).isoformat() if value else None

    chosen_date, skip_date, late_date = map(day, ("SETTLEMENT_DATE", "SETTLEMENT_SKIP_DATE", "SETTLEMENT_LATE_DATE"))
    late_hours = float(os.getenv("SETTLEMENT_LATE_HOURS") or "6")
    if not 0 < late_hours < float("inf"):
        raise ValueError("SETTLEMENT_LATE_HOURS must be finite and positive")
    resend = os.getenv("SETTLEMENT_RESEND", "0") == "1"
    paced = replay_speed() > 0 and not chosen_date
    if late_date and not paced:
        raise ValueError("SETTLEMENT_LATE_DATE needs REPLAY_SPEED above 0 and no SETTLEMENT_DATE")
    client = boto3.client("s3", endpoint_url=os.environ["MINIBANK_S3_ENDPOINT"],
                          region_name="us-east-1", config=Config(s3={"addressing_style": "path"}))
    bucket = os.environ["MINIBANK_S3_BUCKET"]
    fields = ("record_type", "event_id", "event_date", "amount", "currency", "row_count")
    start, end = replay_bound("REPLAY_START"), replay_bound("REPLAY_END")
    first_event, approved = None, {}
    for row in json_lines(PREPARED / "card_transactions.jsonl"):
        event_time = datetime.fromisoformat(row["event_time"])
        if first_event is None and (start is None or event_time >= start):
            first_event = event_time
        details = approved.setdefault(row["event_time"][:10], [])
        if row["approved"]:
            details.append((row["event_id"], row["amount"], row["currency"]))
    files, total = 0, 0

    def upload(row):
        nonlocal files, total
        event_date = row["event_date"]
        key = f"landing/settlement/{event_date}.csv"
        if event_date == skip_date:
            record_chaos("settlement-file", "skip_file", key=key)
            feed.add("landing/settlement", {"key": key, "event_date": event_date}, "skip_file")
            print(f"Skipped s3://{bucket}/{key}")
            return
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=fields)
        writer.writeheader()
        details = approved[event_date]
        for event_id, amount, currency in details:
            writer.writerow({"record_type": "detail", "event_id": event_id,
                             "event_date": event_date, "amount": amount, "currency": currency})
        writer.writerow({"record_type": "trailer", "event_date": event_date, "row_count": len(details)})
        content = buffer.getvalue().encode("utf-8")
        client.put_object(Bucket=bucket, Key=key, Body=content, ContentType="text/csv")
        if resend:
            client.put_object(Bucket=bucket, Key=key, Body=content, ContentType="text/csv")
            record_chaos("settlement-file", "resend_file", key=key)
        if event_date == late_date:
            record_chaos("settlement-file", "late_file", key=key, hours=late_hours)
        summary = {"key": key, "event_date": event_date, "transactions": len(details), "bytes": len(content)}
        feed.add("landing/settlement", summary, *(["late_file"] if event_date == late_date else []))
        if resend:
            feed.add("landing/settlement", summary, "resend_file")
        files += 1
        total += len(details)
        report(rows=total, files=files)
        print(f"s3://{bucket}/{key} ({len(details)} transactions)")

    if paced:
        def until_file_is_ready(row):
            late = timedelta(hours=late_hours) if row["event_date"] == late_date else timedelta()
            return (timedelta(days=1) + late).total_seconds()

        options = f"{skip_date}/{late_date}/{late_hours if late_date else None}/{resend}"
        variant = "" if options == "None/None/None/False" else f"-{sha256(options.encode()).hexdigest()[:16]}"
        replay_all([Stream("settlement_days", upload, hold=until_file_is_ready, variant=variant,
                           origin=first_event)])
        return
    if chosen_date and chosen_date not in approved:
        raise ValueError(f"No prepared card transactions found for SETTLEMENT_DATE={chosen_date}")
    for event_date in [chosen_date] if chosen_date else approved:
        midnight = datetime.fromisoformat(f"{event_date}T00:00:00+00:00")
        if chosen_date or ((start is None or midnight >= start) and (end is None or midnight < end)):
            upload({"event_date": event_date})


if __name__ == "__main__":
    publishers = {"core-banking": core_banking, "card-gateway": card_gateway, "settlement-file": settlement_files}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", choices=publishers)
    publishers[parser.parse_args().source]()
