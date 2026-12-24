"""Publish the prepared inputs through the simulated source systems."""

import argparse
import csv
import io
import json
import os
from datetime import date
from itertools import groupby
from pathlib import Path

from services.common import PREPARED, chaos_level, json_lines, record_chaos, replay
from services.status import observe


@observe("core-banking")
def core_banking(report):
    import psycopg

    with psycopg.connect(connect_timeout=10) as db:
        with db.transaction(), db.cursor() as cursor:
            cursor.execute(Path(__file__).with_name("core_banking.sql").read_text(encoding="utf-8"))
            cursor.executemany("""
                INSERT INTO customers (customer_id, address, city, state)
                VALUES (%(customer_id)s, %(address)s, %(city)s, %(state)s) ON CONFLICT DO NOTHING
            """, json_lines(PREPARED / "customers.jsonl"))
            cursor.executemany("""
                INSERT INTO cards (customer_id, card_index, brand, card_type, opened_on, credit_limit)
                VALUES (%(customer_id)s, %(card_index)s, %(brand)s, %(card_type)s, %(opened_on)s, %(credit_limit)s)
                ON CONFLICT DO NOTHING
            """, json_lines(PREPARED / "cards.jsonl"))

        def insert_transfer(row):
            with db.transaction(), db.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO bank_accounts (bank_id, account_id) VALUES (%s, %s)
                    ON CONFLICT DO NOTHING
                """, [(row["from_bank"], row["from_account"]), (row["to_bank"], row["to_account"])])
                cursor.execute("""
                    INSERT INTO transfers (
                        event_id, event_time, emitted_at, from_bank, from_account, to_bank, to_account,
                        amount_paid, payment_currency, amount_received, receiving_currency, payment_format
                    ) VALUES (
                        %(event_id)s, %(event_time)s, %(emitted_at)s, %(from_bank)s, %(from_account)s,
                        %(to_bank)s, %(to_account)s, %(amount_paid)s, %(payment_currency)s,
                        %(amount_received)s, %(receiving_currency)s, %(payment_format)s
                    ) ON CONFLICT DO NOTHING
                """, row)

        delivered = replay("transfers", insert_transfer, on_progress=report)
    print(f"Core banking replay finished: {delivered} transfer records processed")


@observe("card-gateway")
def card_gateway(report):
    from kafka import KafkaProducer

    level = chaos_level()
    run_id = os.getenv("REPLAY_RUN_ID", "default")
    logs = Path(os.environ["MINIBANK_AUTH_LOG_PATH"])
    logs.parent.mkdir(parents=True, exist_ok=True)
    producer = KafkaProducer(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        acks="all",
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    try:
        with logs.open("a", encoding="utf-8") as auth_logs:
            def publish(row):
                event_id = row["event_id"]
                number = int(event_id[:8], 16)
                duplicate = level > 0 and number % 20 == 0
                auth_logs.write((json.dumps(row) + "\n") * (2 if duplicate else 1))
                auth_logs.flush()
                os.fsync(auth_logs.fileno())
                if duplicate:
                    record_chaos("card-gateway", "duplicate", run_id=run_id, event_id=event_id,
                                 topic="card.auth_logs")
                if not row["approved"]:
                    return
                topic = "card.transactions"
                key = f"{row['customer_id']}:{row['card_index']}".encode()
                if level == 2 and number % 25 == 0:
                    record_chaos("card-gateway", "drop", run_id=run_id, event_id=event_id, topic=topic)
                    return
                producer.send(topic, key=key, value=row).get(timeout=15)
                if duplicate:
                    producer.send(topic, key=key, value=row).get(timeout=15)
                    record_chaos("card-gateway", "duplicate", run_id=run_id, event_id=event_id, topic=topic)
                elif level == 2 and number % 31 == 0:
                    producer.send(topic, key=key, value={**row, "amount": "invalid"}).get(timeout=15)
                    record_chaos("card-gateway", "invalid_amount", run_id=run_id, event_id=event_id, topic=topic)

            delivered = replay("card_transactions", publish, on_progress=report)
    finally:
        producer.close(timeout=15)
    print(f"Card gateway replay finished: {delivered} authorization attempts processed")


@observe("settlement-file")
def settlement_files(report):
    import boto3
    from botocore.config import Config

    chosen_date = os.getenv("SETTLEMENT_DATE")
    skip_date = os.getenv("SETTLEMENT_SKIP_DATE")
    chosen_date = date.fromisoformat(chosen_date).isoformat() if chosen_date else None
    skip_date = date.fromisoformat(skip_date).isoformat() if skip_date else None
    resend = os.getenv("SETTLEMENT_RESEND", "0") == "1"
    client = boto3.client("s3", endpoint_url=os.environ["MINIBANK_S3_ENDPOINT"],
                          region_name="us-east-1", config=Config(s3={"addressing_style": "path"}))
    events = json_lines(PREPARED / "card_transactions.jsonl")
    bucket = os.environ["MINIBANK_S3_BUCKET"]
    fields = ("record_type", "event_id", "event_date", "amount", "currency", "row_count")
    matched = 0
    files, total = 0, 0
    for event_date, group in groupby(events, key=lambda row: row["event_time"][:10]):
        if chosen_date and event_date != chosen_date:
            continue
        matched += 1
        key = f"landing/settlement/{event_date}.csv"
        if event_date == skip_date:
            record_chaos("settlement-file", "skip_file", key=key)
            print(f"Skipped s3://{bucket}/{key}")
            continue
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=fields)
        writer.writeheader()
        count = 0
        for row in group:
            if row["approved"]:
                writer.writerow({"record_type": "detail", "event_id": row["event_id"],
                                 "event_date": event_date, "amount": row["amount"], "currency": row["currency"]})
                count += 1
        writer.writerow({"record_type": "trailer", "event_date": event_date, "row_count": count})
        content = buffer.getvalue().encode("utf-8")
        client.put_object(Bucket=bucket, Key=key, Body=content, ContentType="text/csv")
        if resend:
            client.put_object(Bucket=bucket, Key=key, Body=content, ContentType="text/csv")
            record_chaos("settlement-file", "resend_file", key=key)
        files += 1
        total += count
        report(rows=total, files=files)
        print(f"s3://{bucket}/{key} ({count} transactions)")
    if chosen_date and not matched:
        raise ValueError(f"No prepared card transactions found for SETTLEMENT_DATE={chosen_date}")


if __name__ == "__main__":
    publishers = {"core-banking": core_banking, "card-gateway": card_gateway, "settlement-file": settlement_files}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", choices=publishers)
    publishers[parser.parse_args().source]()
