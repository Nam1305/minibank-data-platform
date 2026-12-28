"""Load prepared card data into a separate Silver table for reconciliation tests."""

import argparse

from common import create_spark_session, table_path


PREPARED_SCHEMA = """
    event_id STRING, event_time TIMESTAMP, emitted_at TIMESTAMP,
    customer_id INT, card_index INT, amount STRING, currency STRING, mcc STRING,
    merchant_id STRING, entry_mode STRING, merchant_city STRING, merchant_state STRING,
    channel STRING, approved BOOLEAN
"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input_path", help="Prepared card_transactions.jsonl")
    args = parser.parse_args()
    spark = create_spark_session("minibank-preview-card-transactions")
    try:
        rows = spark.read.schema(PREPARED_SCHEMA).json(args.input_path).where("approved").drop("approved")
        rows = rows.withColumn("amount", rows.amount.cast("decimal(18,2)"))
        rows.write.format("delta").mode("overwrite").save(table_path("silver", "card_transactions_preview"))
    finally:
        spark.stop()
