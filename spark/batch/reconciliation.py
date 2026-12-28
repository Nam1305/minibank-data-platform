"""Build the Gold card reconciliation report from the Silver tables."""

import os

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import create_spark_session, table_path


def build_report(spark, card_table="card_transactions"):
    cards = spark.read.format("delta").load(table_path("silver", card_table)).alias("card")
    settlements = spark.read.format("delta").load(table_path("silver", "settlements")).alias("settlement")
    dates = spark.read.format("delta").load(table_path("silver", "settlement_file_dates")).select(
        F.col("event_date").alias("card_date"), F.lit(True).alias("file_available")
    )

    report = (
        cards.join(settlements, F.col("card.event_id") == F.col("settlement.event_id"), "full_outer")
        .withColumn("card_date", F.to_date("card.event_time"))
        .join(dates, "card_date", "left")
        .select(
            F.coalesce("card.event_id", "settlement.event_id").alias("event_id"),
            F.coalesce("settlement.event_date", "card_date").alias("event_date"),
            F.col("card.amount").alias("card_amount"),
            F.col("settlement.amount").alias("settlement_amount"),
            F.col("card.currency").alias("card_currency"),
            F.col("settlement.currency").alias("settlement_currency"),
            F.col("settlement._file_name"),
            F.when(F.col("card.event_id").isNull(), "missing_in_kafka")
            .when(F.col("settlement.event_id").isNull() & F.col("file_available"), "missing_in_settlement")
            .when(F.col("settlement.event_id").isNull(), "settlement_file_missing")
            .when(F.col("card.amount") == F.col("settlement.amount"), "matched")
            .otherwise("amount_mismatch")
            .alias("status"),
        )
    )

    bronze_path = table_path("bronze", "card_transactions")
    if not DeltaTable.isDeltaTable(spark, bronze_path):
        return report.withColumn("kafka_copies", F.lit(None).cast("long"))

    copies = (
        spark.read.format("delta").load(bronze_path)
        .select(F.get_json_object("payload", "$.event_id").alias("event_id"))
        .where(F.col("event_id").isNotNull())
        .groupBy("event_id")
        .agg(F.count("*").alias("kafka_copies"))
    )
    return report.join(copies, "event_id", "left").fillna({"kafka_copies": 0})


if __name__ == "__main__":
    spark = create_spark_session("minibank-reconciliation")
    try:
        report = build_report(spark, os.getenv("MINIBANK_CARD_SILVER_TABLE", "card_transactions"))
        report.write.format("delta").mode("overwrite").save(table_path("gold", "reconciliation_report"))
    finally:
        spark.stop()
