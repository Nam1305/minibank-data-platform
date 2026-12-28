"""Keep raw settlement lines and the latest observed line order for each file."""

import os

from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from common import create_spark_session, merge_new_rows, table_path


HEADER = "record_type,event_id,event_date,amount,currency,row_count"
SOURCE = "settlement-file"


def read_files(spark, path):
    try:
        contents = spark.read.text(path, wholetext=True)
    except AnalysisException as error:
        if error.getErrorClass() != "PATH_NOT_FOUND":
            raise
        contents = spark.createDataFrame([], "value string")

    lines = F.split(F.regexp_replace("value", r"(\r\n|\n|\r)\z", ""), r"\r\n|\n|\r")
    return (
        contents.select(F.input_file_name().alias("_file_name"), F.col("value"), lines.alias("lines"))
        .withColumn(
            "lines",
            F.when(F.col("value") == "", F.array())
            .when(F.element_at("lines", 1) == HEADER, F.slice("lines", 2, F.size("lines") - 1))
            .otherwise(F.col("lines")),
        )
        .select("_file_name", "lines", F.current_timestamp().alias("_ingested_at"))
    )


def ingest(spark, path):
    files = read_files(spark, path).persist()
    try:
        rows = (
            files.select("_file_name", "_ingested_at", F.explode("lines").alias("payload"))
            .withColumn("_source", F.lit(SOURCE))
            .withColumn("ingest_date", F.to_date("_ingested_at"))
            .dropDuplicates(["_file_name", "payload"])
        )
        merge_new_rows(
            spark, rows, table_path("bronze", "settlements"), ("_file_name", "payload"),
            partition_by="ingest_date",
        )

        # Publish the manifest after its raw lines are committed. Repeated lines
        # and files with no data lines still have a representation here.
        manifests = files.select(
            "_file_name", "_ingested_at", F.transform("lines", lambda line: F.sha2(line, 256)).alias("line_ids")
        )
        manifest_path = table_path("bronze", "settlement_files")
        if not DeltaTable.isDeltaTable(spark, manifest_path):
            manifests.limit(0).write.format("delta").mode("ignore").save(manifest_path)
        (
            DeltaTable.forPath(spark, manifest_path).alias("target")
            .merge(manifests.alias("source"), "target._file_name = source._file_name")
            .whenMatchedUpdateAll("target.line_ids <> source.line_ids")
            .whenNotMatchedInsertAll()
            .execute()
        )
    finally:
        files.unpersist()


if __name__ == "__main__":
    spark = create_spark_session("minibank-bronze-settlements")
    try:
        ingest(spark, os.environ["MINIBANK_SETTLEMENT_INPUT"])
    finally:
        spark.stop()
