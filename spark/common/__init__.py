"""Spark session and Delta tables shared by the MiniBank jobs."""

import os

from delta.tables import DeltaTable
from pyspark.sql import SparkSession


def create_spark_session(app_name):
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def table_path(layer, name):
    return f"{os.environ['MINIBANK_LAKE_PATH'].rstrip('/')}/{layer}/{name}"


def merge_new_rows(spark, rows, path, keys, *, partition_by=None):
    """Insert rows with unique source keys and retain any rows already written."""
    if not DeltaTable.isDeltaTable(spark, path):
        writer = rows.limit(0).write.format("delta").mode("ignore")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer.save(path)

    condition = " AND ".join(f"target.{key} = source.{key}" for key in keys)
    (
        DeltaTable.forPath(spark, path).alias("target")
        .merge(rows.alias("source"), condition)
        .whenNotMatchedInsertAll()
        .execute()
    )
