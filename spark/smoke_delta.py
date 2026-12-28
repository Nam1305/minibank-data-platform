"""Verify the development runtime can write and read a small Delta table."""

import os

from common import create_spark_session, table_path


def main():
    path = os.environ.get("MINIBANK_SMOKE_PATH") or table_path("smoke", "delta")
    spark = create_spark_session("minibank-delta-smoke")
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
