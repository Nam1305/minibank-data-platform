"""Validate each settlement file before publishing its details and date."""

from pyspark.sql import Window, functions as F

from batch.bronze_settlements import SOURCE
from common import create_spark_session, merge_new_rows, table_path


CSV_SCHEMA = (
    "record_type STRING, event_id STRING, event_date STRING, amount STRING, "
    "currency STRING, row_count STRING, _corrupt_record STRING"
)


def parse_files(spark):
    manifests = spark.read.format("delta").load(table_path("bronze", "settlement_files"))
    file_lines = manifests.select(
        "_file_name", "_ingested_at", F.sha2(F.to_json("line_ids"), 256).alias("_file_version"),
        F.posexplode_outer("line_ids").alias("line_number", "line_id"),
    )
    raw_lines = spark.read.format("delta").load(table_path("bronze", "settlements")).select(
        "_file_name", "payload", F.sha2("payload", 256).alias("line_id")
    )
    raw_rows = file_lines.join(raw_lines, ["_file_name", "line_id"], "left")
    return (
        raw_rows.withColumn("record", F.from_csv("payload", CSV_SCHEMA, {"mode": "PERMISSIVE"}))
        .select("_file_name", "_file_version", "_ingested_at", "line_number", "payload", "record.*")
        .withColumn("event_date", F.expr("try_cast(event_date AS DATE)"))
        .withColumn("amount", F.when(F.col("amount").rlike(r"^[+-]?\d+(\.\d{1,2})?$"),
                                    F.expr("try_cast(amount AS DECIMAL(18,2))")))
        .withColumn("row_count", F.expr("try_cast(row_count AS BIGINT)"))
    )


def validate_files(rows):
    detail = F.col("record_type") == "detail"
    trailer = F.col("record_type") == "trailer"
    valid_record = (
        F.col("_corrupt_record").isNull() & F.col("event_date").isNotNull()
        & (
            (detail & (F.length(F.trim("event_id")) > 0) & F.col("amount").isNotNull()
             & F.col("currency").rlike(r"^[A-Z]{3}$"))
            | (trailer & (F.col("row_count") >= 0))
        )
    )
    return (
        rows.groupBy("_file_name", "_file_version", "_ingested_at")
        .agg(
            F.count(F.when(detail, 1)).alias("detail_count"),
            F.countDistinct(F.when(detail, F.col("event_id"))).alias("distinct_events"),
            F.count(F.when(trailer, 1)).alias("trailer_count"),
            F.max(F.when(trailer, F.col("row_count"))).alias("expected_details"),
            F.max(F.when(trailer, F.col("line_number"))).alias("trailer_position"),
            F.max("line_number").alias("last_position"),
            F.min("event_date").alias("first_date"),
            F.max("event_date").alias("event_date"),
            F.count(F.when(F.col("line_number").isNotNull() & ~F.coalesce(valid_record, F.lit(False)), 1))
            .alias("invalid_rows"),
            F.sort_array(F.collect_list(F.struct("line_number", "payload"))).alias("lines"),
        )
        .withColumn(
            "reason",
            F.when(F.col("trailer_count") == 0, "missing_trailer")
            .when(F.col("trailer_count") > 1, "multiple_trailers")
            .when(F.col("invalid_rows") > 0, "invalid_settlement_row")
            .when(F.col("detail_count") != F.col("expected_details"), "trailer_row_count_mismatch")
            .when(F.col("trailer_position") != F.col("last_position"), "trailer_not_last")
            .when(F.col("first_date") != F.col("event_date"), "inconsistent_event_date")
            .when(F.col("distinct_events") != F.col("detail_count"), "duplicate_event_id"),
        )
    )


def publish(spark):
    rows = parse_files(spark).persist()
    files = validate_files(rows).persist()
    try:
        quarantine = files.where(F.col("reason").isNotNull()).select(
            F.lit(SOURCE).alias("source"),
            F.concat_ws("#", "_file_name", "_file_version").alias("source_ref"),
            F.lit(None).cast("string").alias("event_id"),
            F.concat_ws("\n", F.transform("lines", lambda line: line.payload)).alias("payload"),
            "reason", "_ingested_at",
        )
        merge_new_rows(spark, quarantine, table_path("silver", "quarantine"), ("source", "source_ref"))

        valid_files = files.where(F.col("reason").isNull())
        details = (
            rows.where(F.col("record_type") == "detail")
            .join(valid_files.select("_file_name"), "_file_name", "left_semi")
            .select("event_id", "event_date", "amount", "currency", "_file_name")
        )
        # A duplicate event in different files still has a single Silver key.
        priority = Window.partitionBy("event_id").orderBy("_file_name")
        details = (
            details.withColumn("priority", F.row_number().over(priority))
            .where("priority = 1")
            .drop("priority")
        )
        details.write.format("delta").mode("overwrite").save(table_path("silver", "settlements"))
        valid_files.select("event_date").distinct().write.format("delta").mode("overwrite").save(
            table_path("silver", "settlement_file_dates")
        )
    finally:
        files.unpersist()
        rows.unpersist()


if __name__ == "__main__":
    spark = create_spark_session("minibank-silver-settlements")
    try:
        publish(spark)
    finally:
        spark.stop()
