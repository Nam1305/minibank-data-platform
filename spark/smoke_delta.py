"""Verify the development runtime can write and read a small Delta table."""

import os

from pyspark.sql import SparkSession


def main():
    path = os.environ.get("MINIBANK_SMOKE_PATH", "/var/lib/minibank/lake/smoke/delta")
    spark = SparkSession.builder.appName("minibank-delta-smoke").getOrCreate()
    try:
        spark.range(3).write.format("delta").mode("overwrite").save(path)
        rows = spark.read.format("delta").load(path).orderBy("id").collect()
        ids = [row.id for row in rows]
        if ids != [0, 1, 2]:
            raise RuntimeError(f"Delta read returned unexpected IDs: {ids}")
        print(f"Delta smoke passed: wrote and read {len(ids)} rows at {path}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
